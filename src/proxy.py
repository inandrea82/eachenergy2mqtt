import asyncio
import logging
import time
import os
from diagnostics import Diagnostics

from solarman import FrameParser
from cloud_transactions import CloudTransactionRegistry

log = logging.getLogger("proxy")


class SolarmanProxy:

    def __init__(self, logger_ip, serial,
                 cloud_host, cloud_port):

        self.logger_ip = logger_ip
        self.serial = serial
        self.cloud_host = cloud_host
        self.cloud_port = cloud_port
        self.sessions = {}
        self.session_activity = {}
        self.bridge = None
        self.telemetry_observer = None
        self.cloud_transactions = CloudTransactionRegistry()
        self.write_locks = {}
        self.max_session_age = float(
            os.getenv("MODBUS_DIAGNOSTICS_MAX_SESSION_AGE", "30")
        )
        self.diagnostics = Diagnostics(self)

        self.final_ack_delay_enabled = (
            os.getenv("FINAL_ACK_DELAY_ENABLED", "false").lower()
            == "true"
        )
        self.final_ack_delay_seconds = float(
            os.getenv("FINAL_ACK_DELAY_SECONDS", "30")
        )

        if not 0 <= self.final_ack_delay_seconds <= 120:
            raise ValueError("Invalid final ACK delay")

        self.final_ack_tasks = {}

        log.info(
            "FINAL ACK DELAY enabled=%s seconds=%.1f",
            self.final_ack_delay_enabled,
            self.final_ack_delay_seconds
        )

    def select_logger(self):

        now = time.monotonic()

        active = [
            writer
            for writer in self.sessions.values()
            if not writer.is_closing()
        ]

        if any(
            writer not in self.session_activity
            for writer in active
        ):
            raise ConnectionError(
                "New logger session awaiting validation"
            )

        candidates = [
            (timestamp, writer)
            for writer, timestamp in self.session_activity.items()
            if writer in active
            and now - timestamp <= self.max_session_age
        ]

        if not candidates:
            raise ConnectionError(
                "No fresh validated logger session"
            )

        timestamp, writer = max(
            candidates,
            key=lambda item: item[0]
        )

        log.info(
            "SELECTED LOGGER %s age=%.1fs",
            writer.get_extra_info("peername"),
            now - timestamp
        )

        return writer

    def register_activity(self, frame, writer):

        if frame["serial"] != self.serial:
            return

        if writer.is_closing():
            return

        if frame["control"] == 0x4110:

            log.info(
                "LOGGER SESSION VALIDATED %s",
                writer.get_extra_info("peername")
            )

            for peer, old_writer in list(
                self.sessions.items()
            ):
                if old_writer is writer:
                    continue

                log.info(
                    "CLOSING SUPERSEDED SESSION %s",
                    peer
                )

                self.session_activity.pop(
                    old_writer, None
                )

                old_writer.close()

        elif writer not in self.session_activity:
            return

        self.session_activity[writer] = time.monotonic()

    def write_lock(self, writer):

        if writer not in self.write_locks:
            self.write_locks[writer] = asyncio.Lock()

        return self.write_locks[writer]

    async def send_cloud_frame(self, frame, writer):

        async with self.write_lock(writer):

            excluded = set()

            if self.bridge is not None:
                excluded = self.bridge.transactions.reserved_sequences(
                    writer
                )

            raw = self.cloud_transactions.register(
                writer, frame, excluded
            )

            if frame["control"] == 0x4510:
                log.info(
                    "CLOUD COMMAND RAW TX: %s",
                    raw.hex(" ")
                )

            writer.write(raw)
            await writer.drain()

    async def delayed_final_ack(self, frame, writer):

        peer = writer.get_extra_info("peername")
        started = time.monotonic()

        try:
            await asyncio.sleep(self.final_ack_delay_seconds)

            if writer.is_closing():
                log.warning("FINAL ACK ABORTED peer=%s", peer)
                return

            await self.send_cloud_frame(frame, writer)

            self.diagnostics.cloud_frame(writer, frame)

            log.info(
                "FINAL ACK RELEASED peer=%s seq=0x%04X elapsed=%.3fs",
                peer,
                frame["sequence"],
                time.monotonic() - started
            )

        except asyncio.CancelledError:
            log.info(
                "FINAL ACK CANCELLED peer=%s elapsed=%.3fs",
                peer,
                time.monotonic() - started
            )
            raise

        except Exception as exc:
            log.warning(
                "FINAL ACK ERROR peer=%s error=%s",
                peer, exc
            )
            writer.close()

        finally:
            pending = self.final_ack_tasks.get(writer, {})
            pending.pop(frame["sequence"], None)

    def defer_final_ack(self, frame, writer):

        pending = self.final_ack_tasks.setdefault(writer, {})
        sequence = frame["sequence"]

        if sequence in pending:
            log.info(
                "FINAL ACK DUPLICATE seq=0x%04X",
                sequence
            )
            return

        log.info(
            "FINAL ACK DEFERRED peer=%s seq=0x%04X delay=%.1fs",
            writer.get_extra_info("peername"),
            sequence,
            self.final_ack_delay_seconds
        )

        pending[sequence] = asyncio.create_task(
            self.delayed_final_ack(frame, writer)
        )

    async def relay(self, reader, writer,
                    direction, logger_writer):

        parser = FrameParser()

        while True:
            data = await reader.read(4096)

            if not data:
                log.info("%s EOF", direction)
                return

            for frame in parser.feed(data):

                log.info(
                    "%s SN=%s TYPE=0x%04X LEN=%s SEQ=0x%04X",
                    direction,
                    frame["serial"],
                    frame["control"],
                    len(frame["raw"]),
                    frame["sequence"]
                )

                if direction == "CLOUD -> LOGGER":

                    if (
                        self.final_ack_delay_enabled
                        and frame["control"] == 0x1710
                        and frame["serial"] == self.serial
                    ):
                        self.defer_final_ack(frame, logger_writer)
                        continue

                    await self.send_cloud_frame(
                        frame, logger_writer
                    )

                    self.diagnostics.cloud_frame(
                        logger_writer, frame
                    )

                    continue

                if direction == "LOGGER -> CLOUD":

                    self.register_activity(
                        frame, logger_writer
                    )

                    self.diagnostics.logger_frame(
                        logger_writer, frame
                    )

                    if self.bridge is not None:
                        if self.bridge.intercept(
                            frame, logger_writer
                        ):
                            log.info(
                                "LOCAL RESPONSE INTERCEPTED"
                            )
                            continue

                    raw = self.cloud_transactions.restore(
                        logger_writer, frame
                    )

                    if frame["control"] == 0x1510:
                        log.info(
                            "CLOUD COMMAND RAW RX: %s",
                            raw.hex(" ")
                        )

                    writer.write(raw)

                    self.diagnostics.forwarded(
                        logger_writer, frame
                    )

                    await writer.drain()

                    if frame["control"] == 0x4210:
                        if self.telemetry_observer is not None:
                            try:
                                self.telemetry_observer(frame)
                            except Exception:
                                log.warning("TELEMETRY OBSERVER FAILED; cloud frame already forwarded")
                        log.info(
                            "TELEMETRY: %s",
                            frame["raw"].hex(" ")
                        )

    async def handle_logger(self, reader, writer):

        peer = writer.get_extra_info("peername")

        if not peer or peer[0] != self.logger_ip:
            log.warning("Rejected connection: %s", peer)
            writer.close()
            await writer.wait_closed()
            return

        log.info("LOGGER CONNECTED %s", peer)

        cloud_writer = None
        tasks = []

        self.sessions[peer] = writer

        try:
            cloud_reader, cloud_writer = await asyncio.wait_for(
                asyncio.open_connection(
                    self.cloud_host,
                    self.cloud_port
                ),
                timeout=10
            )

            log.info(
                "CLOUD CONNECTED %s",
                cloud_writer.get_extra_info("peername")
            )

            tasks = [
                asyncio.create_task(
                    self.relay(
                        reader,
                        cloud_writer,
                        "LOGGER -> CLOUD",
                        writer
                    )
                ),
                asyncio.create_task(
                    self.relay(
                        cloud_reader,
                        writer,
                        "CLOUD -> LOGGER",
                        writer
                    )
                )
            ]

            done, pending = await asyncio.wait(
                tasks,
                return_when=asyncio.FIRST_COMPLETED
            )

            for task in done:
                task.result()

        except Exception as exc:
            log.warning(
                "Session error %s: %s", peer, exc
            )

        finally:
            self.sessions.pop(peer, None)
            self.session_activity.pop(writer, None)
            writer.close()

            for task in tasks:
                task.cancel()

            if tasks:
                await asyncio.gather(
                    *tasks,
                    return_exceptions=True
                )

            delayed = list(
                self.final_ack_tasks.pop(writer, {}).values()
            )

            for task in delayed:
                task.cancel()

            if delayed:
                await asyncio.gather(
                    *delayed,
                    return_exceptions=True
                )

            await self.diagnostics.remove_session(writer)

            if self.bridge is not None:
                self.bridge.remove_session(writer)

            self.cloud_transactions.remove_session(writer)
            self.write_locks.pop(writer, None)

            for stream in (writer, cloud_writer):
                if stream is not None:
                    stream.close()

            for stream in (writer, cloud_writer):
                if stream is not None:
                    try:
                        await asyncio.wait_for(
                            stream.wait_closed(),
                            timeout=5
                        )
                    except Exception:
                        pass

            log.info("LOGGER DISCONNECTED %s", peer)
