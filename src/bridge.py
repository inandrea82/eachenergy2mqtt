import asyncio
import logging
import secrets

from solarman import FrameParser, build_frame
from modbus import parse_read_request, extract_response

log = logging.getLogger("bridge")


class ModbusBridge:

    def __init__(self, proxy):
        self.proxy = proxy
        self.lock = asyncio.Lock()
        self.pending = None
        self.timeout = 15

    def intercept(self, frame, logger_writer):

        pending = self.pending

        if pending is None:
            return False

        if pending["future"].done():
            return False

        if logger_writer is not pending["writer"]:
            return False

        if frame["serial"] != self.proxy.serial:
            return False

        if (frame["sequence"] & 0xFF) != pending["sequence"]:
            return False

        rtu = extract_response(
            frame,
            pending["request"]
        )

        if rtu is None:
            return False

        pending["future"].set_result(frame)

        log.info("MODBUS RESPONSE: %s", rtu.hex(" "))

        return True

    async def execute(self, frame):

        request = parse_read_request(frame)

        if frame["serial"] != self.proxy.serial:
            raise ValueError("Invalid logger serial")

        async with self.lock:

            sessions = list(self.proxy.sessions.values())

            if len(sessions) != 1:
                raise ConnectionError(
                    "No unique active logger session"
                )

            writer = sessions[0]

            if writer.is_closing():
                raise ConnectionError("Logger disconnected")

            sequence = secrets.randbelow(256)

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
