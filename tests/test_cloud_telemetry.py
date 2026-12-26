import asyncio
import json
import struct
import time
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch
from zoneinfo import ZoneInfo

from cloud_telemetry import CloudReading, CloudTelemetry, decode_cloud_telemetry
from mqtt_publisher import MqttConfig, MqttPublisher
from poller import NativePoller
from solarman import build_frame, parse_frame
from test_mqtt import FakeMqtt, until
from test_poller import GroupClient

SERIAL = 123456
ZONE = ZoneInfo("Europe/Rome")
MEASURED = datetime(2026, 12, 10, 7, 23, 36, tzinfo=timezone.utc)
EXPECTED = {
    2: {"state": "running", "state_raw": 1, "inverter_temperature": 29.6, "heatsink_temperature": 14.2},
    0x34: {"pv1_voltage": 268.0, "pv1_current": 0.7, "pv1_power": 192.7,
           "pv2_voltage": 175.0, "pv2_current": 1.4, "pv2_power": 250.2, "pv_power": 442.9},
    0x06: {"ac_voltage": 240.0, "grid_frequency": 50.02, "ac_current": 1.61},
    9: {"grid_power": 2339.0, "grid_feed_power": -2339.0},
    8: {"load_power": 2781.0, "load_energy_today": 5.319, "load_energy_total": 107.258},
}


def cloud_payload(measured=MEASURED):
    """Synthetic, identity-free fixture using the observed PHS6K-M1 layout."""
    p = bytearray(633)
    p[0] = 1
    p[15:21] = bytes.fromhex("01 00 49 03 00 00")
    p[37:53] = b"EACHENERGY".ljust(16, b" ")
    p[53:69] = b"PHS6K-M1".ljust(16, b" ")
    local = measured.astimezone(ZONE) if measured.tzinfo else measured
    p[165:172] = struct.pack(">HBBBBB", local.year, local.month, local.day,
                              local.hour, local.minute, local.second)
    for offset, value, size, signed in (
        (79, 1, 2, False), (103, 296, 2, True), (105, 142, 2, True),
        (115, 2680, 2, False), (117, 7, 2, False), (119, 1927, 2, False),
        (121, 1750, 2, False), (123, 14, 2, False), (125, 2502, 2, False),
        (127, 5000, 2, False), (129, 100, 2, False), (131, 50000, 2, False),
        (214, 2400, 2, False), (216, 5002, 2, False), (218, 161, 2, True),
        (256, -23390, 4, True), (449, 27810, 4, True),
        (453, 5319, 4, False), (457, 107258, 4, False),
    ):
        p[offset:offset + size] = value.to_bytes(size, "big", signed=signed)
    return p


def decode(payload=None, received=None, **kwargs):
    raw = build_frame(0x4210, 1, SERIAL, cloud_payload() if payload is None else payload)
    return decode_cloud_telemetry(raw, SERIAL, received or MEASURED + timedelta(seconds=3),
                                  100, ZONE, **kwargs)


class CloudDecoderTests(unittest.TestCase):
    def test_scoped_profile_decodes_five_groups_with_distinct_cloud_pv_stride(self):
        result = decode()
        self.assertEqual(result.groups, EXPECTED)
        self.assertEqual(result.measured_at, MEASURED)
        self.assertEqual(result.received_at, MEASURED + timedelta(seconds=3))
        # These metadata bytes vary across actual Dec7/Dec9 captures and
        # must not be mistaken for a fixed profile signature.
        p = cloud_payload(); p[16:21] = bytes.fromhex("00 42 00 00 00")
        self.assertEqual(decode(p).groups, EXPECTED)

    def test_signed_temperatures_current_power_and_unknown_state(self):
        p = cloud_payload()
        p[79:81] = (123).to_bytes(2, "big")
        p[103:105] = (-25).to_bytes(2, "big", signed=True)
        p[218:220] = (-161).to_bytes(2, "big", signed=True)
        p[256:260] = (12340).to_bytes(4, "big", signed=True)
        p[449:453] = (-500).to_bytes(4, "big", signed=True)
        groups = decode(p).groups
        self.assertEqual(groups[2]["state"], "unknown")
        self.assertEqual(groups[2]["state_raw"], 123)
        self.assertEqual(groups[2]["inverter_temperature"], -2.5)
        self.assertEqual(groups[0x06]["ac_current"], -1.61)
        self.assertEqual(groups[9]["grid_power"], -1234)
        self.assertEqual(groups[8]["load_power"], -50)

    def test_all_truncated_payload_lengths_and_extra_bytes_are_rejected(self):
        p = cloud_payload()
        for size in range(len(p)):
            with self.subTest(size=size), self.assertRaises(ValueError):
                decode(p[:size])
        with self.assertRaises(ValueError):
            decode(p + b"\x00")

    def test_history_unknown_profile_bad_date_and_future_do_not_become_current_data(self):
        for offset, value in ((0, 0x81), (0, 2), (15, 2), (37, 0), (53, 0), (167, 13)):
            p = cloud_payload(); p[offset] = value
            with self.subTest(offset=offset, value=value), self.assertRaises(ValueError):
                decode(p)
        with self.assertRaises(ValueError):
            decode(received=MEASURED - timedelta(seconds=1))
        with self.assertRaises(ValueError):
            decode(received=MEASURED.replace(tzinfo=None))

    def test_checksum_identity_and_control_are_validated(self):
        good = build_frame(0x4210, 1, SERIAL, cloud_payload())
        bad = bytearray(good); bad[-2] ^= 1
        for raw in (bad, build_frame(0x4210, 1, SERIAL + 1, cloud_payload()),
                    build_frame(0x4310, 1, SERIAL, cloud_payload())):
            with self.subTest(raw=bytes(raw[:11])), self.assertRaises(ValueError):
                decode_cloud_telemetry(raw, SERIAL, MEASURED, 100, ZONE)

    def test_dst_nonexistent_or_ambiguous_measurements_are_rejected(self):
        for date in (datetime(2026, 3, 29, 2, 30), datetime(2026, 10, 25, 2, 30)):
            with self.subTest(date=date), self.assertRaises(ValueError):
                decode(cloud_payload(date))


class CloudIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.native = GroupClient()
        self.poller = NativePoller(self.native)

    def reading(self, age=3, groups=None):
        now = datetime.now(timezone.utc)
        return CloudReading(now - timedelta(seconds=age), now, time.monotonic(),
                            EXPECTED if groups is None else groups)

    async def test_recent_cloud_fills_mqtt_with_true_timestamp_and_defers_native_queries(self):
        reading = self.reading()
        self.assertEqual(self.poller.accept_cloud_reading(reading), 5)
        self.assertTrue(await self.poller.poll_once(due_only=True))
        self.assertEqual(self.native.selectors, [])
        client = FakeMqtt()
        publisher = MqttPublisher(self.poller.store, SERIAL, MqttConfig("broker"))
        await publisher.publish_snapshot(client)
        states = [json.loads(p) for t, p, _ in client.published if t.endswith("/state")]
        self.assertEqual(len(states), 5)
        self.assertTrue(all(p["source"] == "cloud" for p in states))
        self.assertTrue(all(p["last_success"] == reading.measured_at.isoformat() for p in states))
        global_data = next(json.loads(p) for t, p, _ in client.published if t == publisher.base + "/diagnostics")
        self.assertEqual(global_data["last_reading"], reading.measured_at.isoformat())
        self.assertEqual(global_data["received_at"], reading.received_at.isoformat())

    async def test_old_cloud_is_never_fresh_and_cannot_postpone_native_fallback(self):
        reading = self.reading(age=121)
        self.poller.accept_cloud_reading(reading)
        self.assertGreaterEqual(self.poller.groups[2].data_age, 121)
        self.assertTrue(await self.poller.poll_once(due_only=True))
        self.assertEqual(self.native.selectors, [2, 0x34, 0x06, 9, 8])
        self.assertTrue(all(g.source == "native" for g in self.poller.groups.values()))

    async def test_duplicates_and_out_of_order_cloud_never_reset_measurement_age(self):
        reading = self.reading(age=31)
        self.poller.accept_cloud_reading(reading)
        version = self.poller.groups[2].last_success_monotonic
        duplicate = CloudReading(reading.measured_at, reading.received_at + timedelta(seconds=15),
                                 reading.received_monotonic + 15, EXPECTED)
        self.assertEqual(self.poller.accept_cloud_reading(duplicate), 0)
        self.assertEqual(self.poller.groups[2].last_success_monotonic, version)
        self.assertEqual(self.poller.last_reading, reading.measured_at)
        older = self.reading(age=120)
        self.assertEqual(self.poller.accept_cloud_reading(older), 0)

    async def test_newer_native_data_wins_against_old_cloud(self):
        await self.poller.poll_once()
        original = self.poller.last_value.copy()
        stamp = self.poller.last_reading
        self.assertEqual(self.poller.accept_cloud_reading(self.reading(age=120)), 0)
        self.assertEqual(self.poller.last_value, original)
        self.assertEqual(self.poller.last_reading, stamp)

    async def test_partial_cloud_coverage_only_defers_covered_query(self):
        self.poller.accept_cloud_reading(self.reading(groups={9: EXPECTED[9]}))
        await self.poller.poll_once(due_only=True)
        self.assertEqual(self.native.selectors, [2, 0x34, 0x06, 8])
        self.assertEqual(self.poller.groups[9].source, "cloud")
        self.assertEqual(self.poller.groups[9].skipped_reads, 1)

    async def test_push_during_a_native_request_is_seen_before_subsequent_queries(self):
        original_read = self.native.read_query
        async def read(selector):
            self.poller.accept_cloud_reading(self.reading())
            return await original_read(selector)
        self.native.read_query = read
        await self.poller.poll_once(due_only=True)
        self.assertEqual(self.native.selectors, [2])

    async def test_cloud_push_extends_deadline_without_slipping_another_full_interval(self):
        clock = SimpleNamespace(now=0)
        real_now = datetime.now(timezone.utc)
        sleeps = []
        async def sleep(delay):
            sleeps.append(delay)
            if len(sleeps) == 1:
                # Push at t15 while the original t30 wakeup is pending.
                stamp = real_now + timedelta(seconds=15)
                self.poller.accept_cloud_reading(CloudReading(stamp, stamp, 15, EXPECTED))
                clock.now = 30
            else:
                raise asyncio.CancelledError
        with patch("poller.time", SimpleNamespace(monotonic=lambda: clock.now)), \
                patch("poller.asyncio.sleep", sleep):
            with self.assertRaises(asyncio.CancelledError):
                await self.poller.run()
        self.assertEqual(sleeps, [30, 15])
        self.assertEqual(len(self.native.selectors), 5)

    async def test_consumer_error_is_contained_and_bounded_queue_keeps_latest(self):
        with self.assertRaises(ValueError):
            CloudTelemetry(SERIAL, self.poller.accept_cloud_reading, queue_size=0)
        calls = []
        def consume(reading):
            calls.append(reading)
            if len(calls) == 1:
                raise RuntimeError("consumer failed")
            return 5
        consumer = CloudTelemetry(SERIAL, consume, queue_size=2)
        for seq in range(3):
            frame = parse_frame(build_frame(0x4210, seq, SERIAL,
                                           cloud_payload(datetime.now(timezone.utc) - timedelta(seconds=5))))
            consumer.offer(frame)
        self.assertEqual(consumer.dropped, 1)
        self.assertEqual(consumer.queue.qsize(), 2)
        with self.assertLogs("cloud_telemetry", level="WARNING"):
            task = asyncio.create_task(consumer.run())
            try:
                await until(lambda: len(calls) == 2)
                self.assertFalse(task.done())
                self.assertEqual(consumer.invalid, 1)
                self.assertEqual(consumer.accepted, 1)
            finally:
                task.cancel(); await asyncio.gather(task, return_exceptions=True)

    async def test_failed_queries_keep_cycle_pacing_even_with_overdue_cloud_values(self):
        now = datetime.now(timezone.utc)
        self.poller.accept_cloud_reading(CloudReading(now - timedelta(seconds=121), now, 0, EXPECTED))
        self.native.results = dict.fromkeys(self.native.results)
        sleeps = []
        async def stop(delay):
            sleeps.append(delay)
            raise asyncio.CancelledError
        with patch("poller.time", SimpleNamespace(monotonic=lambda: 0)), \
                patch("poller.asyncio.sleep", stop):
            with self.assertRaises(asyncio.CancelledError):
                await self.poller.run()
        self.assertEqual(sleeps, [30])

    async def test_native_reply_latency_keeps_five_queries_in_one_normal_cycle(self):
        clock = SimpleNamespace(now=0)
        original_read = self.native.read_query
        async def read(selector):
            clock.now += 0.1
            return await original_read(selector)
        self.native.read_query = read
        sleeps = []
        async def sleep(delay):
            sleeps.append(delay)
            if len(sleeps) == 2:
                raise asyncio.CancelledError
            clock.now += delay
        with patch("poller.time", SimpleNamespace(monotonic=lambda: clock.now)), \
                patch("poller.asyncio.sleep", sleep):
            with self.assertRaises(asyncio.CancelledError):
                await self.poller.run()
        self.assertEqual(self.native.selectors, [2, 0x34, 0x06, 9, 8] * 2)
        for delay in sleeps:
            self.assertAlmostEqual(delay, 29.5)

    async def test_history_wrong_serial_and_other_frame_types_are_not_queued(self):
        consumer = CloudTelemetry(SERIAL, self.poller.accept_cloud_reading)
        p = cloud_payload(); p[0] = 0x81
        for raw in (build_frame(0x4210, 1, SERIAL, p),
                    build_frame(0x4210, 1, SERIAL + 1, cloud_payload()),
                    build_frame(0x4310, 1, SERIAL, cloud_payload())):
            consumer.offer(parse_frame(raw))
        self.assertTrue(consumer.queue.empty())

    async def test_old_push_proves_connectivity_without_making_values_recent(self):
        self.poller.accept_cloud_reading(self.reading(age=121))
        client = FakeMqtt()
        publisher = MqttPublisher(self.poller.store, SERIAL, MqttConfig("broker"))
        await publisher.publish_snapshot(client)
        status = next(p for t, p, _ in client.published if t == publisher.logger_status_topic)
        self.assertEqual(status, "online")
        self.assertGreaterEqual(self.poller.groups[2].data_age, 121)
