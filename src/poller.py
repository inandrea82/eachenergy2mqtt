import asyncio
import logging
import time

from dataclasses import asdict, dataclass
from datetime import datetime, timezone

from eachenergy import QUERY_GROUPS, validate_query_selector

log = logging.getLogger("poller")


@dataclass
class PollGroup:
    value: dict | None = None
    last_success: datetime | None = None
    last_success_monotonic: float | None = None
    successful_reads: int = 0
    failed_reads: int = 0
    consecutive_failures: int = 0

    @property
    def data_age(self):
        if self.last_success_monotonic is None:
            return None
        return time.monotonic() - self.last_success_monotonic


class NativePoller:

    def __init__(
        self,
        client,
        interval=15.0,
        summary_interval=60.0,
        selectors=None,
    ):

        if min(interval, summary_interval) <= 0:
            raise ValueError("Invalid polling interval")

        self.client = client
        self.interval = interval
        self.summary_interval = summary_interval

        selected = tuple(QUERY_GROUPS) if selectors is None else tuple(selectors)
        if not selected or len(set(selected)) != len(selected):
            raise ValueError("Invalid polling query selection")
        for selector in selected:
            validate_query_selector(selector)
        self.groups = {selector: PollGroup() for selector in selected}

        self.last_value = None
        self.last_success = None
        self.last_success_monotonic = None

        self.cycles = 0
        self.successful_cycles = 0
        self.failed_cycles = 0
        self.partial_cycles = 0
        self.consecutive_failures = 0

    @property
    def data_age(self):

        if self.last_success_monotonic is None:
            return None

        return (
            time.monotonic()
            - self.last_success_monotonic
        )

    async def poll_once(self):

        self.cycles += 1
        started = time.monotonic()

        succeeded = 0
        for selector, group in self.groups.items():
            query_started = time.monotonic()
            reading = await self.client.read_query(selector)
            if reading is None:
                group.failed_reads += 1
                group.consecutive_failures += 1
                log.warning(
                    "POLL GROUP FAILED group=%s selector=0x%02X consecutive=%s age=%s",
                    QUERY_GROUPS[selector], selector,
                    group.consecutive_failures, group.data_age,
                )
                continue

            group.value = dict(reading)
            group.last_success = datetime.now(timezone.utc)
            group.last_success_monotonic = time.monotonic()
            group.successful_reads += 1
            group.consecutive_failures = 0
            self.last_value = {**(self.last_value or {}), **group.value}
            succeeded += 1
            log.info(
                "POLL GROUP SUCCESS group=%s selector=0x%02X values=%s latency=%.3fs",
                QUERY_GROUPS[selector], selector, group.value,
                time.monotonic() - query_started,
            )

        # Combined freshness is that of the oldest group, and stays unknown
        # while any selected group has never returned a valid reading.
        if all(g.last_success_monotonic is not None for g in self.groups.values()):
            self.last_success = min(g.last_success for g in self.groups.values())
            self.last_success_monotonic = min(
                g.last_success_monotonic for g in self.groups.values()
            )

        complete = succeeded == len(self.groups)
        if complete:
            self.successful_cycles += 1
            self.consecutive_failures = 0
        else:
            self.failed_cycles += 1
            self.consecutive_failures += 1
            if succeeded:
                self.partial_cycles += 1

        log.info(
            "POLL CYCLE %s groups=%s/%s latency=%.3fs",
            "SUCCESS" if complete else "PARTIAL" if succeeded else "FAILED",
            succeeded, len(self.groups), time.monotonic() - started,
        )
        return complete

    def summary(self):

        return {
            "cycles": self.cycles,
            "successful_cycles": self.successful_cycles,
            "failed_cycles": self.failed_cycles,
            "partial_cycles": self.partial_cycles,
            "consecutive_failures": self.consecutive_failures,
            "connected": self.client.connected,
            "data_age": self.data_age,
            "last_success": (
                self.last_success.isoformat()
                if self.last_success is not None
                else None
            ),
            "client": asdict(self.client.stats),
            "groups": {
                QUERY_GROUPS[selector]: {
                    "selector": f"0x{selector:02X}",
                    "values": group.value,
                    "data_age": group.data_age,
                    "last_success": (
                        group.last_success.isoformat()
                        if group.last_success is not None else None
                    ),
                    "successful_reads": group.successful_reads,
                    "failed_reads": group.failed_reads,
                    "consecutive_failures": group.consecutive_failures,
                }
                for selector, group in self.groups.items()
            },
        }

    async def run(self):

        log.info(
            "NATIVE POLLER START interval=%.1fs groups=%s",
            self.interval,
            ",".join(QUERY_GROUPS[selector] for selector in self.groups),
        )

        last_summary = time.monotonic()

        try:
            while True:

                started = time.monotonic()

                success = await self.poll_once()

                now = time.monotonic()

                if now - last_summary >= self.summary_interval:

                    log.info(
                        "NATIVE POLL SUMMARY %s",
                        self.summary(),
                    )

                    last_summary = now

                elapsed = time.monotonic() - started

                delay = max(0, self.interval - elapsed)

                if not success:
                    # Exhausted retries must not lead to an immediate new cycle.
                    delay = max(5.0, delay)

                await asyncio.sleep(delay)

        finally:

            await self.client.close()

            log.info(
                "NATIVE POLLER STOP %s",
                self.summary(),
            )
