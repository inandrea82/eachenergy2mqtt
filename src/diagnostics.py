import asyncio
import logging
import os
import time
import json

from collections import Counter
from dataclasses import dataclass, field

from solarman import build_modbus_read, parse_frame
from modbus import parse_read_request, extract_response
from eachenergy import (
    extract_native_response,
    decode_eco_settings,
)

log = logging.getLogger("diagnostics")

MATRIX = (
    (1, 3, 0),
    (1, 3, 100),
    (1, 3, 1000),
    (1, 4, 0),
    (1, 4, 100),
    (1, 4, 1000),
    (2, 3, 0),
    (2, 3, 1000),
    (2, 4, 0),
    (2, 4, 1000),
)


@dataclass
class SessionStats:
    received: int = 0
    forwarded: int = 0
    acknowledgements: int = 0
    requests: int = 0
    valid: int = 0
    exceptions: int = 0
    unknown: int = 0
    timeouts: int = 0
    errors: int = 0
    unknown_frames: int = 0
    pending_acks: Counter = field(default_factory=Counter)


class Diagnostics:

    def __init__(self, proxy):
        self.proxy = proxy

        self.enabled = os.getenv(
            "MODBUS_DIAGNOSTICS_ENABLED", "false"
        ).lower() in ("true", "1", "yes")

        self.timeout = float(os.getenv(
            "MODBUS_DIAGNOSTICS_TIMEOUT", "15"
        ))

        self.interval = float(os.getenv(
            "MODBUS_DIAGNOSTICS_INTERVAL", "2"
        ))

        self.max_requests = int(os.getenv(
            "MODBUS_DIAGNOSTICS_MAX_REQUESTS", "10"
        ))

        if self.timeout <= 0 or self.interval < 0:
            raise ValueError("Invalid diagnostics timing")

        if not 1 <= self.max_requests <= 32:
            raise ValueError("Invalid diagnostics request limit")

        self.mode = os.getenv(
            "DIAGNOSTICS_MODE", "modbus"
        ).lower()

        if self.mode not in (
            "modbus", "eachenergy", "passive"
        ):
            raise ValueError("Invalid diagnostics mode")

        self.native_complete = False
        self.native_attempted = set()

        self.cursor = 0
        self.sessions = {}
        self.tasks = {}
        self.lock = asyncio.Lock()

        log.info(
            "DIAGNOSTICS enabled=%s mode=%s timeout=%s interval=%s",
            self.enabled, self.mode,
            self.timeout, self.interval
        )

    def stats(self, writer):
        return self.sessions.setdefault(
            writer, SessionStats()
        )

    def logger_frame(self, writer, frame):
        if frame["serial"] != self.proxy.serial:
            return

        if frame["control"] == 0x4210:
            self.stats(writer).received += 1

    def forwarded(self, writer, frame):
        if frame["serial"] != self.proxy.serial:
            return

        if frame["control"] != 0x4210:
            return

        stats = self.stats(writer)
        stats.forwarded += 1
        stats.pending_acks[frame["sequence"] >> 8] += 1

    def unknown_response(self, writer, sequence, frame):
        stats = self.stats(writer)
        stats.unknown_frames += 1

        log.info(
            "DIAG UNKNOWN FRAME seq=%s payload=%s",
            sequence, frame["payload"].hex(" ")
        )

    def cloud_frame(self, writer, frame):
        if frame["serial"] != self.proxy.serial:
            return

        if frame["control"] != 0x1210:
            return

        stats = self.stats(writer)
        sequence = frame["sequence"] >> 8

        if stats.pending_acks[sequence] <= 0:
            return

        stats.pending_acks[sequence] -= 1

        if stats.pending_acks[sequence] == 0:
            del stats.pending_acks[sequence]

        stats.acknowledgements += 1

        log.info(
            "DIAG PUSH ACK received=%s forwarded=%s ack=%s",
            stats.received,
            stats.forwarded,
            stats.acknowledgements
        )

        if not self.enabled or self.mode == "passive":
            return

        if self.mode == "eachenergy":
            if self.native_complete:
                return

            if writer in self.native_attempted:
                return

        elif self.cursor >= len(MATRIX):
            return

        if stats.requests >= self.max_requests:
            return

        task = self.tasks.get(writer)

        if task is not None and not task.done():
            return

        if self.mode == "eachenergy":
            self.tasks[writer] = asyncio.create_task(
                self.run_native(writer)
            )
        else:
            self.tasks[writer] = asyncio.create_task(
                self.run(writer)
            )

    async def run_native(self, writer):
        stats = self.stats(writer)

        try:
            async with self.lock:
                await asyncio.sleep(self.interval)

                if self.native_complete:
                    return

                if writer in self.native_attempted:
                    return

                if self.proxy.select_logger() is not writer:
                    return

                if self.proxy.bridge is None:
                    return

                self.native_attempted.add(writer)

                stats.requests += 1
                started = time.monotonic()

                log.info(
                    "DIAG NATIVE TEST parameter=0x00EB"
                )

                response = await self.proxy.bridge.execute_eco(
                    expected_writer=writer,
                    timeout=self.timeout
                )

                native = extract_native_response(
                    parse_frame(response)
                )

                groups = decode_eco_settings(native)

                stats.valid += 1
                self.native_complete = True

                log.info(
                    "DIAG NATIVE SUCCESS parameter=0x00EB "
                    "groups=%s latency=%.3fs",
                    len(groups),
                    time.monotonic() - started
                )

                log.info(
                    "EACHENERGY ECO SETTINGS: %s",
                    json.dumps(groups)
                )

        except asyncio.TimeoutError:
            stats.timeouts += 1
            self.native_complete = True

            log.warning("DIAG NATIVE TIMEOUT")

        except ConnectionError as exc:
            stats.errors += 1

            log.warning(
                "DIAG NATIVE SESSION LOST: %s", exc
            )

        except asyncio.CancelledError:
            log.info("DIAG NATIVE SESSION CANCELLED")
            raise

        except Exception as exc:
            stats.errors += 1
            self.native_complete = True

            log.warning(
                "DIAG NATIVE ERROR: %s", exc
            )

        finally:
            self.summary(writer)

    async def run(self, writer):
        stats = self.stats(writer)

        try:
            async with self.lock:
                await asyncio.sleep(self.interval)

                while (
                    self.cursor < len(MATRIX)
                    and stats.requests < self.max_requests
                ):
                    try:
                        selected = self.proxy.select_logger()
                    except ConnectionError:
                        break

                    if selected is not writer:
                        break

                    if self.proxy.bridge is None:
                        break

                    slave, function, address = MATRIX[self.cursor]

                    raw = build_modbus_read(
                        self.proxy.serial,
                        0,
                        slave,
                        function,
                        address,
                        1
                    )

                    frame = parse_frame(raw)
                    request = parse_read_request(frame)

                    index = self.cursor + 1
                    stats.requests += 1
                    previous_unknown = stats.unknown_frames

                    log.info(
                        "DIAG TEST %s/%s slave=%s fc=%s addr=%s",
                        index, len(MATRIX),
                        slave, function, address
                    )

                    try:
                        response = await self.proxy.bridge.execute(
                            frame,
                            expected_writer=writer,
                            timeout=self.timeout
                        )

                    except asyncio.TimeoutError:
                        self.cursor += 1

                        if stats.unknown_frames > previous_unknown:
                            stats.unknown += 1

                            log.warning(
                                "DIAG RESULT test=%s UNKNOWN_RESPONSE",
                                index
                            )
                        else:
                            stats.timeouts += 1

                            log.warning(
                                "DIAG RESULT test=%s NO_RESPONSE",
                                index
                            )

                    except ConnectionError as exc:
                        stats.errors += 1

                        log.warning(
                            "DIAG SESSION LOST test=%s error=%s",
                            index, exc
                        )

                        break

                    except Exception as exc:
                        stats.errors += 1

                        log.warning(
                            "DIAG ERROR test=%s error=%s",
                            index, exc
                        )

                        break

                    else:
                        rtu = extract_response(
                            parse_frame(response), request
                        )

                        if rtu is None:
                            stats.errors += 1
                            break

                        self.cursor += 1

                        if rtu[1] & 0x80:
                            stats.exceptions += 1

                            log.info(
                                "DIAG RESULT test=%s MODBUS_EXCEPTION code=%s",
                                index, rtu[2]
                            )
                        else:
                            stats.valid += 1

                            log.info(
                                "DIAG RESULT test=%s VALID_RTU=%s",
                                index, rtu.hex(" ")
                            )

                    await asyncio.sleep(self.interval)

                if self.cursor >= len(MATRIX):
                    log.info("DIAG MATRIX COMPLETE")

        except asyncio.CancelledError:
            log.info("DIAG SESSION CANCELLED")
            raise

        finally:
            self.summary(writer)

    def summary(self, writer):
        stats = self.sessions.get(writer)

        if stats is None:
            return

        log.info(
            "SESSION SUMMARY peer=%s "
            "received=%s forwarded=%s ack=%s "
            "requests=%s valid=%s exceptions=%s "
            "unknown=%s timeouts=%s errors=%s progress=%s/%s",
            writer.get_extra_info("peername"),
            stats.received,
            stats.forwarded,
            stats.acknowledgements,
            stats.requests,
            stats.valid,
            stats.exceptions,
            stats.unknown,
            stats.timeouts,
            stats.errors,
            (
                int(self.native_complete)
                if self.mode == "eachenergy"
                else self.cursor
            ),
            1 if self.mode == "eachenergy" else len(MATRIX)
        )

    async def remove_session(self, writer):
        task = self.tasks.pop(writer, None)

        if task is not None:
            if not task.done():
                task.cancel()

            await asyncio.gather(
                task, return_exceptions=True
            )

        self.summary(writer)
        self.sessions.pop(writer, None)
        self.native_attempted.discard(writer)
