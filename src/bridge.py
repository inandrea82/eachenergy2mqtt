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
        self.transactions.remove_session(writer)

    async def execute(self, frame):

        request = parse_read_request(frame)

        if frame["serial"] != self.proxy.serial:
            raise ValueError("Invalid logger serial")

        async with self.lock:

            writer = self.proxy.select_logger()

            if writer.is_closing():
                raise ConnectionError("Logger disconnected")

            transaction = self.transactions.allocate(
                writer, request
            )
            sequence = transaction.sequence

            raw = build_frame(
                frame["control"],
                sequence,
                frame["serial"],
                frame["payload"]
            )

            future = asyncio.get_running_loop().create_future()

            self.pending = {
                "future": future,
                "sequence": sequence,
                "request": request,
                "writer": writer,
            }

            try:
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
                    timeout=self.timeout
                )

                return build_frame(
                    response["control"],
                    (response["sequence"] & 0xFF00)
                    | (frame["sequence"] & 0xFF),
                    response["serial"],
                    response["payload"]
                )

            finally:
                self.transactions.expire(writer, sequence)
                self.pending = None

                if not future.done():
                    future.cancel()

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
