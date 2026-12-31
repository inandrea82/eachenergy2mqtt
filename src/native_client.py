import asyncio
import logging
from dataclasses import dataclass

from modbus import extract_response, parse_read_request
from solarman import FrameParser, build_frame, build_modbus_read
from eachenergy import (
    STATUS_SELECTOR,
    build_solarman_query_read,
    extract_query_response,
    validate_query_selector,
)

log = logging.getLogger("native_client")


class NativeTimeout(TimeoutError):

    def __init__(self, phase):
        super().__init__(f"Native {phase} timeout")
        self.phase = phase


@dataclass
class NativeStats:
    connections: int = 0
    requests: int = 0
    valid: int = 0
    timeouts: int = 0
    connect_timeouts: int = 0
    write_timeouts: int = 0
    response_timeouts: int = 0
    stale_closures: int = 0
    errors: int = 0
    retries: int = 0
    unmatched: int = 0
    unsolicited: int = 0
    invalid: int = 0
    short_responses: int = 0


class NativeClient:

    def __init__(
        self,
        host,
        port,
        serial,
        timeout=3.0,
        retries=2,
        retry_delay=2.0,
        reconnect_delay=5.0,
        connect_timeout=3.0,
    ):
        if min(timeout, connect_timeout) <= 0:
            raise ValueError("Invalid timeout")

        if retries < 0:
            raise ValueError("Invalid retries")

        if min(retry_delay, reconnect_delay) < 0:
            raise ValueError("Invalid delay")

        self.host = host
        self.port = port
        self.serial = serial

        self.timeout = timeout
        self.retries = retries
        self.retry_delay = retry_delay
        self.reconnect_delay = reconnect_delay
        self.connect_timeout = connect_timeout

        self.reader = None
        self.writer = None
        self.reader_task = None

        self.sequence = 0
        self.consecutive_timeouts = 0
        self.pending = None
        self.pending_selector = None
        self.pending_modbus = None
        self.lock = asyncio.Lock()

        self.stats = NativeStats()

    @property
    def connected(self):
        return (
            self.writer is not None
            and not self.writer.is_closing()
            and self.reader_task is not None
            and not self.reader_task.done()
        )

    async def connect(self):

        if self.connected and self.sequence < 255:
            return

        await self.close()

        self.reader, self.writer = await asyncio.wait_for(
            asyncio.open_connection(self.host, self.port),
            timeout=self.connect_timeout,
        )

        self.sequence = 0
        self.consecutive_timeouts = 0
        self.stats.connections += 1

        self.reader_task = asyncio.create_task(
            self.receive_loop(self.reader, self.writer)
        )

        log.info(
            "NATIVE CONNECTED %s:%s connections=%s",
            self.host,
            self.port,
            self.stats.connections,
        )

    async def close(self):

        task = self.reader_task
        writer = self.writer

        self.reader_task = None
        self.reader = None
        self.writer = None

        if self.pending is not None:
            _, future = self.pending

            if not future.done():
                future.cancel()

        self.pending = None
        self.pending_selector = None
        self.pending_modbus = None

        if writer is not None:
            writer.close()

        if task is not None:
            task.cancel()

            await asyncio.gather(
                task,
                return_exceptions=True,
            )

        if writer is not None:
            try:
                await asyncio.wait_for(
                    writer.wait_closed(),
                    timeout=2,
                )
            except (OSError, TimeoutError):
                pass

    async def receive_loop(self, reader, writer):

        parser = FrameParser()

        try:
            while True:

                data = await reader.read(4096)

                if not data:
                    raise ConnectionError(
                        "Logger closed native connection"
                    )

                for frame in parser.feed(data):
                    self.handle_frame(frame)

        except asyncio.CancelledError:
            raise

        except Exception as exc:

            log.warning(
                "NATIVE RECEIVE ERROR: %s", exc
            )

            if self.pending is not None:
                _, future = self.pending

                if not future.done():
                    future.set_exception(
                        ConnectionError(str(exc))
                    )

        finally:
            writer.close()

    def handle_frame(self, frame):

        if frame["serial"] != self.serial:
            self.stats.unmatched += 1
            return

        control = frame["control"]
        sequence = frame["sequence"] & 0xFF

        if control != 0x1510:

            self.stats.unsolicited += 1

            log.debug(
                "NATIVE UNSOLICITED control=0x%04X",
                control,
            )

            return

        short_response = (
            frame["payload"][14:] == b"\x05\x00"
        )

        if short_response:
            self.stats.short_responses += 1

        if self.pending is None:

            self.stats.unmatched += 1
            return

        expected, future = self.pending

        if sequence != expected or future.done():

            self.stats.unmatched += 1

            log.debug(
                "NATIVE UNMATCHED expected=%s received=%s",
                expected,
                sequence,
            )

            return

        if short_response:

            future.set_exception(
                ValueError("SOLARMAN short response: 05 00")
            )

            return

        try:
            if self.pending_modbus is not None:
                if extract_response(frame, self.pending_modbus) is None:
                    raise ValueError("Invalid Modbus response")
                reading = frame
            else:
                reading = extract_query_response(frame, self.pending_selector)

        except ValueError as exc:

            self.stats.invalid += 1

            log.warning(
                "NATIVE INVALID RESPONSE seq=%s: %s",
                sequence,
                exc,
            )

            return

        log.debug(
            "NATIVE RESPONSE seq=%s selector=%s bytes=%s",
            sequence, self.pending_selector, len(frame["payload"]),
        )

        future.set_result(reading)

    async def request_status(self):
        return await self.request_query(STATUS_SELECTOR)

    async def request_query(self, selector):
        validate_query_selector(selector)

        return await self._exchange(selector=selector)

    async def read_modbus(self, frame):
        """Forward a checked RTU read through the same single-flight transport."""
        if frame["serial"] != self.serial:
            raise ValueError("Invalid logger serial")
        request = parse_read_request(frame)

        async def read_once():
            return await self._exchange(modbus=request)

        # A local user request cannot monopolize the poller's retry budget.
        reply = await self._read(read_once, retries=0)
        if reply is None:
            raise ConnectionError("No valid Modbus response")
        # Same sequence convention as the legacy bridge.
        return build_frame(
            reply["control"],
            (reply["sequence"] & 0xFF00) | (frame["sequence"] & 0xFF),
            self.serial, reply["payload"],
        )

    async def _exchange(self, *, selector=None, modbus=None):
        # Record the operation that timed out, even if the transport changes
        # state before the retry loop handles the exception.
        phase = "connect"
        future = None

        try:
            await self.connect()

            self.sequence += 1
            sequence = self.sequence

            future = asyncio.get_running_loop().create_future()

            self.pending = (sequence, future)
            self.pending_selector = selector

            self.pending_modbus = modbus
            if modbus is None:
                request = build_solarman_query_read(self.serial, sequence, selector)
            else:
                # Rebuild the wrapper. No arbitrary client header reaches the logger.
                request = build_modbus_read(self.serial, sequence, **modbus)

            self.stats.requests += 1
            phase = "write"
            self.writer.write(request)

            await asyncio.wait_for(
                self.writer.drain(),
                timeout=self.timeout,
            )

            phase = "response"
            reading = await asyncio.wait_for(
                future,
                timeout=self.timeout,
            )

            self.stats.valid += 1
            self.consecutive_timeouts = 0

            return reading

        except TimeoutError as exc:
            raise NativeTimeout(phase) from exc

        finally:

            self.pending = None
            self.pending_selector = None
            self.pending_modbus = None

            if future is not None:
                if not future.done():
                    future.cancel()
                elif not future.cancelled():
                    future.exception()

    async def read_status(self):
        return await self._read(self.request_status)

    async def read_query(self, selector):
        validate_query_selector(selector)
        if selector == STATUS_SELECTOR:
            return await self.read_status()

        async def request():
            return await self.request_query(selector)

        return await self._read(request)

    async def _read(self, request, *, retries=None):
        if retries is None:
            retries = self.retries

        async with self.lock:

            try:
                for attempt in range(retries + 1):

                    if attempt:
                        self.stats.retries += 1

                    delay = self.retry_delay

                    try:
                        return await request()

                    except NativeTimeout as exc:

                        self.stats.timeouts += 1

                        if exc.phase == "connect":
                            self.stats.connect_timeouts += 1
                        elif exc.phase == "write":
                            self.stats.write_timeouts += 1
                        else:
                            self.stats.response_timeouts += 1

                        if exc.phase != "connect":
                            self.consecutive_timeouts += 1

                        log.warning(
                            "NATIVE TIMEOUT phase=%s attempt=%s/%s consecutive=%s",
                            exc.phase,
                            attempt + 1,
                            retries + 1,
                            self.consecutive_timeouts,
                        )

                        stale = (
                            exc.phase != "connect"
                            and self.consecutive_timeouts >= 3
                        )

                        if stale:
                            self.stats.stale_closures += 1
                            log.warning("NATIVE STALE CONNECTION - CLOSING")

                        if stale or exc.phase == "connect" or not self.connected:
                            await self.close()
                            delay = self.reconnect_delay

                    except ValueError as exc:

                        self.stats.errors += 1

                        log.warning(
                            "NATIVE RESPONSE ERROR: %s", exc
                        )

                    except OSError as exc:

                        self.stats.errors += 1

                        log.warning(
                            "NATIVE CONNECTION ERROR: %s",
                            exc,
                        )

                        await self.close()

                        delay = self.reconnect_delay

                    if attempt < retries:
                        await asyncio.sleep(delay)

                return None

            except asyncio.CancelledError:
                # Cancellation may arrive during a request or a retry delay.
                await self.close()
                raise
