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
    source: str | None = None
    received_at: datetime | None = None
    cloud_updates: int = 0
    skipped_reads: int = 0
    next_poll_monotonic: float | None = None

    @property
    def data_age(self):
        if self.last_success_monotonic is None:
            return None
        return time.monotonic() - self.last_success_monotonic


class NativePoller:

    def __init__(
        self,
        client,
        interval=30.0,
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
        self.last_cloud_contact_monotonic = None

    @property
    def latest_group(self):
        return max((g for g in self.groups.values() if g.last_success is not None),
                   key=lambda g: g.last_success, default=None)

    @property
    def last_reading(self):
        group = self.latest_group
        return group.last_success if group else None

    def _combined_freshness(self):
        if all(g.last_success_monotonic is not None for g in self.groups.values()):
            self.last_success = min(g.last_success for g in self.groups.values())
            self.last_success_monotonic = min(g.last_success_monotonic for g in self.groups.values())

    def accept_cloud_reading(self, reading):
        self.last_cloud_contact_monotonic = reading.received_monotonic
        updated = 0
        for selector, values in reading.groups.items():
            group = self.groups.get(selector)
            if group is None or (group.last_success is not None
                                 and reading.measured_at <= group.last_success):
                continue
            group.value = dict(values)
            group.last_success = reading.measured_at
            # Old cloud samples retain their true age. Repeated receipt is
            # evidence of connectivity, never a new measurement timestamp.
            group.last_success_monotonic = reading.received_monotonic - max(
                0, (reading.received_at - reading.measured_at).total_seconds(),
            )
            group.received_at = reading.received_at
            group.source = "cloud"
            group.next_poll_monotonic = group.last_success_monotonic + self.interval
            group.cloud_updates += 1
            group.consecutive_failures = 0
            self.last_value = {**(self.last_value or {}), **group.value}
            updated += 1
        self._combined_freshness()
        return updated

    @property
    def data_age(self):

        if self.last_success_monotonic is None:
            return None

        return (
            time.monotonic()
            - self.last_success_monotonic
        )

    async def poll_once(self, due_only=False):

        self.cycles += 1
        started = time.monotonic()

        succeeded = 0
        skipped = 0
        for selector, group in self.groups.items():
            # Recheck just before each query: a cloud push may have arrived
            # while a previous native request was awaiting its response.
            if (due_only and group.value is not None and group.next_poll_monotonic is not None
                    and time.monotonic() < group.next_poll_monotonic):
                group.skipped_reads += 1
                skipped += 1
                continue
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
            group.source = "native"
            group.received_at = group.last_success
            # Keep healthy native groups together in a single 30s cycle;
            # variable reply latency must not split them into five cycles.
            group.next_poll_monotonic = started + self.interval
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
        self._combined_freshness()

        complete = succeeded + skipped == len(self.groups)
        if complete:
            self.successful_cycles += 1
            self.consecutive_failures = 0
        else:
            self.failed_cycles += 1
            self.consecutive_failures += 1
            if succeeded or skipped:
                self.partial_cycles += 1

        log.info(
            "POLL CYCLE %s groups=%s/%s skipped=%s latency=%.3fs",
            "SUCCESS" if complete else "PARTIAL" if succeeded else "FAILED",
            succeeded + skipped, len(self.groups), skipped, time.monotonic() - started,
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
                    "source": group.source,
                    "received_at": group.received_at.isoformat() if group.received_at else None,
                    "cloud_updates": group.cloud_updates,
                    "skipped_reads": group.skipped_reads,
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

                success = await self.poll_once(due_only=True)

                now = time.monotonic()

                if now - last_summary >= self.summary_interval:

                    log.info(
                        "NATIVE POLL SUMMARY %s",
                        self.summary(),
                    )

                    last_summary = now

                elapsed = time.monotonic() - started

                delay = max(0, self.interval - elapsed)
                if success and all(g.next_poll_monotonic is not None for g in self.groups.values()):
                    # Earliest group deadline wins. Fresh cloud values push
                    # only covered groups' deadlines; missing/stale groups
                    # retain native fallback instead of stalling all queries.
                    delay = max(0, min(g.next_poll_monotonic
                                       for g in self.groups.values()) - time.monotonic())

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
