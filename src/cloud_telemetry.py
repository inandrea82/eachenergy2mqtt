"""Passive PHS6K-M1 cloud telemetry; never sends or acknowledges frames.

Profile scoped to the observed 633-byte payload. Measurement time is the
inverter's local clock, not the time the proxy receives a buffered packet.
"""

import asyncio
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from eachenergy import INVERTER_STATES
from solarman import parse_frame, TELEMETRY

log = logging.getLogger("cloud_telemetry")


@dataclass(frozen=True)
class CloudReading:
    measured_at: datetime
    received_at: datetime
    received_monotonic: float
    groups: dict


def decode_cloud_telemetry(raw, serial, received_at, received_monotonic, zone):
    frame = parse_frame(raw)
    if frame["control"] != TELEMETRY or frame["serial"] != serial:
        raise ValueError("Unexpected telemetry identity")
    p = frame["payload"]
    if (len(p) != 633 or p[0] != 0x01
            or p[15] != 0x01
            or p[37:53].rstrip(b" ") != b"EACHENERGY"
            or p[53:69].rstrip(b" ") != b"PHS6K-M1"):
        raise ValueError("Unsupported cloud telemetry profile")
    if received_at.tzinfo is None:
        raise ValueError("Timezone-aware receipt time required")
    local = datetime(int.from_bytes(p[165:167], "big"), *p[167:172])
    # Reject nonexistent/ambiguous local times instead of guessing at DST.
    candidates = {
        aware.astimezone(timezone.utc)
        for fold in (0, 1)
        if (aware := local.replace(tzinfo=zone, fold=fold))
        .astimezone(timezone.utc).astimezone(zone).replace(tzinfo=None) == local
    }
    if len(candidates) != 1:
        raise ValueError("Ambiguous or nonexistent inverter time")
    measured = candidates.pop()
    if measured.year < 2000 or measured > received_at:
        raise ValueError("Invalid or future inverter time")

    def field(offset, size, divisor=1, signed=False):
        return int.from_bytes(p[offset:offset + size], "big", signed=signed) / divisor

    state = int.from_bytes(p[79:81], "big")
    pv = {}
    # Cloud records have 6-byte PV slots and 16-bit power, whereas the
    # selected native query has 8-byte slots and 32-bit power.
    for channel in (1, 2):
        offset = 115 + (channel - 1) * 6
        for key, delta in (("voltage", 0), ("current", 2), ("power", 4)):
            pv[f"pv{channel}_{key}"] = field(offset + delta, 2, 10)
    pv["pv_power"] = round(pv["pv1_power"] + pv["pv2_power"], 1)
    feed = field(256, 4, 10, signed=True)
    groups = {
        0x02: {"state": INVERTER_STATES.get(state, "unknown"), "state_raw": state,
               "inverter_temperature": field(103, 2, 10, signed=True),
               "heatsink_temperature": field(105, 2, 10, signed=True)},
        0x34: pv,
        0x36: {"ac_voltage": field(214, 2, 10), "grid_frequency": field(216, 2, 100),
               "ac_current": field(218, 2, 100, signed=True)},
        0x09: {"grid_feed_power": feed, "grid_power": -feed},
        0x08: {"load_power": field(449, 4, 10, signed=True),
               "load_energy_today": field(453, 4, 1000),
               "load_energy_total": field(457, 4, 1000)},
    }
    return CloudReading(measured, received_at, received_monotonic, groups)


class CloudTelemetry:
    def __init__(self, serial, on_reading, timezone_name="Europe/Rome", queue_size=32):
        if queue_size <= 0:
            raise ValueError("Telemetry queue must be bounded")
        self.serial = serial
        self.on_reading = on_reading
        self.zone = ZoneInfo(timezone_name)
        self.queue = asyncio.Queue(maxsize=queue_size)
        self.dropped = 0
        self.invalid = 0
        self.accepted = 0

    def offer(self, frame):
        # Called after cloud forwarding. No parsing, await, broker access or
        # backpressure on the proxy; history/other loggers are not queued.
        if (frame["control"] != TELEMETRY or frame["serial"] != self.serial
                or not frame["payload"] or frame["payload"][0] != 0x01):
            return
        if self.queue.full():
            self.queue.get_nowait()
            self.dropped += 1
        self.queue.put_nowait((frame["raw"], datetime.now(timezone.utc), time.monotonic()))

    async def run(self):
        while True:
            raw, received_at, received_monotonic = await self.queue.get()
            try:
                reading = decode_cloud_telemetry(
                    raw, self.serial, received_at, received_monotonic, self.zone,
                )
                updated = self.on_reading(reading)
                self.accepted += 1
                log.info("CLOUD TELEMETRY sample=%s received=%s updated_groups=%s",
                         reading.measured_at.isoformat(), received_at.isoformat(), updated)
            except Exception as exc:
                # Decoder/consumer failure cannot terminate proxy or polling.
                self.invalid += 1
                log.warning("CLOUD TELEMETRY IGNORED type=%s", type(exc).__name__)
