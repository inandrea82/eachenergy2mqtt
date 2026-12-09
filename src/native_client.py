import asyncio
import logging
from dataclasses import dataclass

from solarman import FrameParser
from eachenergy import (
    build_solarman_eco_read,
    extract_native_response,
    decode_eco_settings,
)

log = logging.getLogger("native_client")


@dataclass
class NativeStats:
    connections: int = 0
    requests: int = 0
    valid: int = 0
    timeouts: int = 0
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
        self.pending = None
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

        if task is not None:
            task.cancel()

            await asyncio.gather(
                task,
                return_exceptions=True,
            )

        if writer is not None:
            writer.close()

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
            native = extract_native_response(frame)
            groups = decode_eco_settings(native)

        except ValueError as exc:

            self.stats.invalid += 1

            log.warning(
                "NATIVE INVALID RESPONSE seq=%s: %s",
                sequence,
                exc,
            )

            return

        future.set_result(groups)

    async def request_eco(self):

        await self.connect()

        self.sequence += 1
        sequence = self.sequence

        future = asyncio.get_running_loop().create_future()

        self.pending = (sequence, future)

        request = build_solarman_eco_read(
            self.serial,
            sequence,
        )

        self.stats.requests += 1

        try:
            self.writer.write(request)

            await asyncio.wait_for(
                self.writer.drain(),
                timeout=self.timeout,
            )

            groups = await asyncio.wait_for(
                future,
                timeout=self.timeout,
            )

            self.stats.valid += 1

            return groups

        finally:

            self.pending = None

            if not future.done():
                future.cancel()
            elif not future.cancelled():
                future.exception()

    async def read_eco(self):

        async with self.lock:

            for attempt in range(self.retries + 1):

                if attempt:
                    self.stats.retries += 1

                delay = self.retry_delay

                try:
                    return await self.request_eco()

                except asyncio.CancelledError:
                    raise

                except TimeoutError:

                    self.stats.timeouts += 1

                    log.warning(
                        "NATIVE TIMEOUT attempt=%s/%s",
                        attempt + 1,
                        self.retries + 1,
                    )

                    if not self.connected:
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

                if attempt < self.retries:
                    await asyncio.sleep(delay)

            return None
