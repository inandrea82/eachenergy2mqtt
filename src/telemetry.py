"""Last valid measurements shared by passive cloud input, polling and MQTT.

This store owns no connections and starts no tasks. Creating or publishing
its state never requires a native client.
"""

import time
from dataclasses import dataclass
from datetime import datetime

from eachenergy import BASE_SELECTORS, validate_query_selector


@dataclass
class ReadingGroup:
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
    # Native cycles share a deadline despite differing response latencies.
    # Cloud input clears it; a poller derives its deadline from sample age.
    next_poll_monotonic: float | None = None

    @property
    def data_age(self):
        if self.last_success_monotonic is None:
            return None
        return time.monotonic() - self.last_success_monotonic


class TelemetryStore:
    def __init__(self, selectors=None):
        selected = BASE_SELECTORS if selectors is None else tuple(selectors)
        if not selected or len(set(selected)) != len(selected):
            raise ValueError("Invalid telemetry group selection")
        for selector in selected:
            validate_query_selector(selector)
        self.groups = {selector: ReadingGroup() for selector in selected}
        self.last_value = None
        self.last_success = None
        self.last_success_monotonic = None
        self.last_cloud_contact_monotonic = None

    @property
    def latest_group(self):
        return max((g for g in self.groups.values() if g.last_success is not None),
                   key=lambda g: g.last_success, default=None)

    @property
    def last_reading(self):
        group = self.latest_group
        return group.last_success if group else None

    @property
    def data_age(self):
        if self.last_success_monotonic is None:
            return None
        return time.monotonic() - self.last_success_monotonic

    def update_freshness(self):
        # Exclude identification records from measurement freshness.
        samples = [g for key, g in self.groups.items() if key not in (0x01, 0xB2)]
        if samples and all(g.last_success_monotonic is not None for g in samples):
            self.last_success = min(g.last_success for g in samples)
            self.last_success_monotonic = min(g.last_success_monotonic for g in samples)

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
            # Receipt proves contact, but does not rejuvenate buffered data.
            group.last_success_monotonic = reading.received_monotonic - max(
                0, (reading.received_at - reading.measured_at).total_seconds(),
            )
            group.received_at = reading.received_at
            group.source = "cloud"
            group.next_poll_monotonic = None
            group.cloud_updates += 1
            group.consecutive_failures = 0
            self.last_value = {**(self.last_value or {}), **group.value}
            updated += 1
        self.update_freshness()
        return updated
