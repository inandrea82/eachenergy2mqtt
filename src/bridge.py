import asyncio
import logging

from solarman import FrameParser, build_frame, MODBUS_RESPONSE
from transactions import TransactionRegistry, TransactionState
from modbus import parse_read_request, extract_response

log = logging.getLogger("bridge")


class ModbusBridge:

    def __init__(self, proxy):
        self.proxy = proxy
        self.lock = asyncio.Lock()
        self.pending = None
        self.timeout = 45
        self.max_local_transactions = 32
        self.transactions = TransactionRegistry()

    def intercept(self, frame, logger_writer):

        if frame["control"] != MODBUS_RESPONSE:
            return False

        if frame["serial"] != self.proxy.serial:
            return False

        sequence = frame["sequence"] & 0xFF

        transaction = self.transactions.lookup(
            logger_writer, sequence
        )

        if transaction is None:
            return False

        log.info(
            "MODBUS RAW RX seq=%s state=%s: %s",
            sequence,
            transaction.state.value,
            frame["raw"].hex(" ")
        )

        if transaction.state != TransactionState.PENDING:
            log.info("MODBUS LATE/DUPLICATE RESPONSE DROPPED")
            return True

        pending = self.pending

        if (
            pending is None
            or pending["writer"] is not logger_writer
            or pending["sequence"] != sequence
            or pending["future"].done()
        ):
            self.transactions.expire(
                logger_writer, sequence
            )
            return True

        rtu = extract_response(
            frame, transaction.request
        )

        if rtu is None:
            diagnostics = getattr(self.proxy, "diagnostics", None)

            if diagnostics is not None:
                diagnostics.unknown_response(
                    logger_writer, sequence, frame
                )

            log.warning(
                "MODBUS UNKNOWN RESPONSE - NOT FORWARDED"
            )
            return True

        self.transactions.complete(
            logger_writer, sequence
        )

        pending["future"].set_result(frame)

        log.info("MODBUS RESPONSE: %s", rtu.hex(" "))

        return True

    def remove_session(self, writer):

        pending = self.pending

        if (
            pending is not None
            and pending["writer"] is writer
            and not pending["future"].done()
        ):
            pending["future"].set_exception(
                ConnectionError("Logger disconnected")
            )

        self.transactions.remove_session(writer)

    async def execute(
        self, frame, expected_writer=None, timeout=None
    ):

        request = parse_read_request(frame)

        if frame["serial"] != self.proxy.serial:
            raise ValueError("Invalid logger serial")

        async with self.lock:

            writer = self.proxy.select_logger()

            if expected_writer is not None and writer is not expected_writer:
                raise ConnectionError("Logger session changed")

            if writer.is_closing():
                raise ConnectionError("Logger disconnected")

            sequence = None
            future = asyncio.get_running_loop().create_future()

            try:
                async with self.proxy.write_lock(writer):

                    if writer.is_closing():
                        raise ConnectionError("Logger disconnected")

                    if self.proxy.select_logger() is not writer:
                        raise ConnectionError("Logger session changed")

                    excluded = (
                        self.proxy.cloud_transactions.reserved_sequences(
                            writer
                        )
                    )

                    if len(
                        self.transactions.reserved_sequences(writer)
                    ) >= self.max_local_transactions:
                        raise RuntimeError(
                            "Local transaction budget exhausted"
                        )

                    transaction = self.transactions.allocate(
                        writer, request, excluded
                    )

                    sequence = transaction.sequence

                    raw = build_frame(
                        frame["control"],
                        sequence,
                        frame["serial"],
                        frame["payload"]
                    )

                    self.pending = {
                        "future": future,
                        "sequence": sequence,
                        "request": request,
                        "writer": writer,
                    }

                    log.info(
                        "MODBUS TX slave=%s fc=%s addr=%s count=%s seq=%s",
                        request["slave"],
                        request["function"],
                        request["address"],
                        request["count"],
                        sequence
                    )

                    writer.write(raw)
                    await writer.drain()

                response = await asyncio.wait_for(
                    future,
                    timeout=self.timeout if timeout is None else timeout
                )

                return build_frame(
                    response["control"],
                    (response["sequence"] & 0xFF00)
                    | (frame["sequence"] & 0xFF),
                    response["serial"],
                    response["payload"]
                )

            finally:
                if sequence is not None:
                    self.transactions.expire(writer, sequence)
                self.pending = None

                if not future.done():
                    future.cancel()
                elif not future.cancelled():
                    future.exception()

    async def handle_client(self, reader, writer):

        peer = writer.get_extra_info("peername")

        log.info("MODBUS CLIENT CONNECTED %s", peer)

        parser = FrameParser()

        try:
            while True:

                data = await reader.read(4096)

                if not data:
                    break

                for frame in parser.feed(data):

                    response = await self.execute(frame)

                    writer.write(response)
                    await writer.drain()

        except asyncio.TimeoutError:
            log.warning("MODBUS TIMEOUT")

        except Exception as exc:
            log.warning("MODBUS ERROR: %s", exc)

        finally:
            writer.close()

            try:
                await writer.wait_closed()
            except Exception:
                pass

            log.info("MODBUS CLIENT DISCONNECTED %s", peer)
