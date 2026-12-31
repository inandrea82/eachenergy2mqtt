import asyncio
import logging
import time

from dataclasses import asdict
from datetime import datetime, timezone

from eachenergy import QUERY_GROUPS
from telemetry import TelemetryStore

log = logging.getLogger("poller")


class NativePoller:

    def __init__(
        self,
        client,
        interval=30.0,
        summary_interval=300.0,
        selectors=None,
        store=None,
        *,
        equipment_interval=1800.0,
        daily_interval=86400.0,
    ):

        if min(interval, summary_interval, equipment_interval, daily_interval) <= 0:
            raise ValueError("Invalid polling interval")

        self.client = client
        self.interval = interval
        self.summary_interval = summary_interval
        self.equipment_interval = equipment_interval
        self.daily_interval = daily_interval

        if store is not None and selectors is not None:
            raise ValueError("Select groups on the shared telemetry store")
        self.store = store if store is not None else TelemetryStore(selectors)

        self.cycles = 0
        self.successful_cycles = 0
        self.failed_cycles = 0
        self.partial_cycles = 0
        self.consecutive_failures = 0

    @property
    def groups(self):
        return self.store.groups

    @property
    def last_value(self):
        return self.store.last_value

    @property
    def last_success(self):
        return self.store.last_success

    @property
    def last_success_monotonic(self):
        return self.store.last_success_monotonic

    @property
    def latest_group(self):
        return self.store.latest_group

    @property
    def last_reading(self):
        return self.store.last_reading

    def accept_cloud_reading(self, reading):
        return self.store.accept_cloud_reading(reading)

    @property
    def data_age(self):
        return self.store.data_age

    def interval_for(self, selector):
        # One request returns a complete group. Keep mixed power/energy
        # groups fast. Only slow the battery when it reports no live voltage.
        if selector == 0x05:  # Equipment settings and bus voltage
            return max(self.equipment_interval, self.interval)
        if selector in (0x01, 0xB2, 0xB6):  # Inverter, battery info and cells
            return max(self.daily_interval, self.interval)
        if selector in (0x03, 0xD1):
            return max(120, self.interval)
        if selector in (0xB0, 0xB1):
            battery = self.groups.get(0xB0)
            if battery and battery.value and battery.value.get("battery_voltage") is None:
                return max(120, self.interval)
        return self.interval

    def _next_poll_time(self, group):
        if group.next_poll_monotonic is not None:
            return group.next_poll_monotonic
        if group.last_success_monotonic is not None:
            return group.last_success_monotonic + self.interval
        return None

    async def poll_once(self, due_only=False):

        self.cycles += 1
        started = time.monotonic()

        succeeded = 0
        skipped = 0
        for selector, group in self.groups.items():
            # Recheck just before each query: a cloud push may have arrived
            # while a previous native request was awaiting its response.
            deadline = self._next_poll_time(group)
            if (due_only and group.value is not None and deadline is not None
                    and time.monotonic() < deadline):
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
            # Preserve the scheduled phase when asyncio wakes slightly late.
            # Otherwise four 30 s sleeps drift past the 120 s deadline.
            # After a long stall start afresh instead of replaying missed polls.
            anchor = started
            if (due_only and group.next_poll_monotonic is not None
                    and 0 <= started - group.next_poll_monotonic < self.interval / 2):
                anchor = group.next_poll_monotonic
            group.next_poll_monotonic = anchor + self.interval_for(selector)
            group.successful_reads += 1
            group.consecutive_failures = 0
            self.store.last_value = {**(self.last_value or {}), **group.value}
            succeeded += 1
            log.debug(
                "POLL GROUP SUCCESS group=%s selector=0x%02X values=%s latency=%.3fs",
                QUERY_GROUPS[selector], selector, group.value,
                time.monotonic() - query_started,
            )

        # Combined freshness is that of the oldest group, and stays unknown
        # while any selected group has never returned a valid reading.
        self.store.update_freshness()

        complete = succeeded + skipped == len(self.groups)
        if complete:
            self.successful_cycles += 1
            self.consecutive_failures = 0
        else:
            self.failed_cycles += 1
            self.consecutive_failures += 1
            if succeeded or skipped:
                self.partial_cycles += 1

        log.debug(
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
                    "interval_seconds": self.interval_for(selector),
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

    def log_summary(self, event):
        log.info(
            "NATIVE POLL %s cycles=%d successful=%d failed=%d partial=%d "
            "connected=%s timeouts=%d reconnects=%d",
            event, self.cycles, self.successful_cycles, self.failed_cycles,
            self.partial_cycles, self.client.connected, self.client.stats.timeouts,
            max(0, self.client.stats.connections - 1),
        )
        if log.isEnabledFor(logging.DEBUG):
            log.debug("POLL DETAILS %s", self.summary())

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

                    self.log_summary("SUMMARY")

                    last_summary = now

                elapsed = time.monotonic() - started

                delay = max(0, self.interval - elapsed)
                deadlines = [self._next_poll_time(g) for g in self.groups.values()]
                if success and all(deadline is not None for deadline in deadlines):
                    # Earliest group deadline wins. Fresh cloud values push
                    # only covered groups' deadlines; missing/stale groups
                    # retain native fallback instead of stalling all queries.
                    delay = max(0, min(deadlines) - time.monotonic())

                if not success:
                    # Exhausted retries must not lead to an immediate new cycle.
                    delay = max(5.0, delay)

                await asyncio.sleep(delay)

        finally:

            await self.client.close()

            self.log_summary("STOP")
