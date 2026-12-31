import asyncio
from contextlib import redirect_stdout
from datetime import timedelta
import io
import json
import struct
import unittest
from unittest.mock import patch

from eachenergy import QUERY_GROUPS
from solarman import TELEMETRY, build_frame
from test_cloud_telemetry import EXPECTED, MEASURED, SERIAL, cloud_payload
from tools import cloud_simulator as sim


def raw(stamp=MEASURED):
    return build_frame(TELEMETRY, 1, SERIAL, cloud_payload(stamp))


def readings():
    return {
        QUERY_GROUPS[k]: {"last_success": MEASURED.isoformat(), "values": v.copy()}
        for k, v in EXPECTED.items()
    }


class CloudTests(unittest.TestCase):
    def setUp(self):
        self.cloud = sim.Cloud()
        self.now = MEASURED + timedelta(seconds=20)

    def test_equal_fields_from_both_inputs(self):
        other = sim.Cloud()
        self.assertEqual(self.cloud.legacy(raw(), self.now)["status"], "accepted")
        messages = readings()
        messages["status"]["values"]["unrelated"] = 99
        self.assertEqual(other.snapshot(messages, self.now)["status"], "accepted")
        values = other.history[-1]["values"]
        self.assertEqual(sum(map(len, values.values())), 19)
        self.assertEqual(values, self.cloud.history[-1]["values"])

    def test_bad_frames_cannot_overwrite(self):
        self.cloud.legacy(raw(), self.now)
        sample = self.cloud.history[-1]
        corrupt = bytearray(raw())
        corrupt[-2] ^= 1
        history = cloud_payload()
        history[0] = 0x81
        for frame in (
            raw()[:-1],
            corrupt,
            build_frame(TELEMETRY, 2, SERIAL + 1, cloud_payload()),
            build_frame(TELEMETRY, 2, SERIAL, history),
            build_frame(0x4510, 2, SERIAL, cloud_payload()),
            raw(self.now + timedelta(seconds=5)),
        ):
            self.assertEqual(self.cloud.legacy(frame, self.now)["status"], "invalid")
        self.assertIs(self.cloud.history[-1], sample)

    def test_invalid_mqtt_and_age(self):
        self.cloud.snapshot(readings(), self.now)
        for val in (True, None, float("inf"), float("nan"), "12"):
            messages = readings()
            messages["grid"]["values"]["grid_power"] = val
            self.assertEqual(
                self.cloud.snapshot(messages, self.now)["status"], "invalid"
            )
        self.assertEqual(self.cloud.snapshot({}, self.now)["status"], "incomplete")
        for date, error in (
            (self.now.replace(tzinfo=None), "invalid"),
            (self.now + timedelta(seconds=1), "invalid"),
            (self.now - timedelta(seconds=61), "stale"),
        ):
            messages = readings()
            messages["pv"]["last_success"] = date.isoformat()
            self.assertEqual(self.cloud.snapshot(messages, self.now)["status"], error)
        self.assertTrue(self.cloud.state(self.now + timedelta(minutes=6))["stale"])
        self.assertEqual(self.cloud.latest, MEASURED)

    def test_oldest_timestamp_and_duplicates(self):
        messages = readings()
        oldest = MEASURED - timedelta(seconds=1)
        messages["pv"]["last_success"] = oldest.isoformat()
        self.cloud.snapshot(messages, self.now)
        self.assertEqual(self.cloud.latest, oldest)
        self.assertEqual(self.cloud.snapshot(messages, self.now)["status"], "duplicate")
        messages["load"]["values"]["load_power"] = 40
        self.assertEqual(self.cloud.snapshot(messages, self.now)["status"], "conflict")
        messages["pv"]["last_success"] = (oldest - timedelta(seconds=2)).isoformat()
        self.assertEqual(
            self.cloud.snapshot(messages, self.now)["status"], "out_of_order"
        )
        self.assertEqual(len(self.cloud.history), 1)

    def test_bounded_history(self):
        for i in range(290):
            t = MEASURED + timedelta(seconds=i * 300)
            self.cloud.legacy(raw(t), t)
        self.assertEqual(len(self.cloud.history), 288)
        self.assertEqual(self.cloud.history[0]["interval_s"], 300)

    def test_wildcards_rejected_before_launch(self):
        for prefix in ("", "test/+", "test/#", "t est"):
            with self.assertRaises(ValueError):
                sim.mqtt_snapshot("localhost", prefix)

    def test_poll_cadence_and_no_delay_once(self):
        with patch.object(sim, "mqtt_snapshot", return_value=readings()), patch.object(
            sim, "utcnow", return_value=self.now
        ), patch.object(sim.time, "monotonic", side_effect=[0, 0, 2]), patch.object(
            sim.time, "sleep", side_effect=KeyboardInterrupt
        ) as sleep, redirect_stdout(
            io.StringIO()
        ):
            self.assertEqual(sim.monitor("localhost", "test", True), 0)
            sleep.assert_not_called()
            with self.assertRaises(KeyboardInterrupt):
                sim.monitor("localhost", "test", False)
            sleep.assert_called_once_with(298)


class LoopbackTests(unittest.IsolatedAsyncioTestCase):
    async def test_demo(self):
        with redirect_stdout(io.StringIO()):
            cloud = await sim.demo()
        self.assertEqual(cloud.counts, {"accepted": 3, "duplicate": 1})
        self.assertEqual([x["interval_s"] for x in cloud.history], [None, 300, 300])

    async def test_fragments_bad_headers_and_reconnection(self):
        cloud = sim.Cloud()

        async def handler(r, w):
            await sim.receive(r, w, cloud, lambda: MEASURED)

        server = await asyncio.start_server(handler, sim.HOST, 0)
        async with server:
            port = server.sockets[0].getsockname()[1]
            for data, expected in [
                (raw()[:7], []),
                (b"xyz", ["bad_header"]),
                (raw() + raw(), ["accepted", "duplicate"]),
            ]:
                with redirect_stdout(io.StringIO()):
                    r, w = await asyncio.open_connection(sim.HOST, port)
                    try:
                        w.write(data[:2])
                        await w.drain()
                        await asyncio.sleep(0)
                        w.write(data[2:])
                        w.write_eof()
                        lines = await asyncio.wait_for(r.read(), 2)
                        self.assertEqual(
                            [json.loads(l)["status"] for l in lines.splitlines()],
                            expected,
                        )
                    finally:
                        w.close()
                        await w.wait_closed()
        self.assertEqual(cloud.counts["truncated"], 1)
        self.assertEqual(len(cloud.history), 1)


class ArchiveTests(unittest.TestCase):
    @staticmethod
    def capture(*packets):
        data = bytes.fromhex("d4c3b2a1") + bytes(20)
        for packet in packets:
            data += struct.pack(
                "<IIII", int(MEASURED.timestamp()) + 20, 0, len(packet), len(packet)
            )
            data += packet
        return io.BytesIO(data)

    def test_isolate_devices_history_and_duplicates(self):
        old = cloud_payload()
        old[0] = 0x81
        stream = self.capture(
            b"other traffic",
            b"prefix" + raw() + raw(),
            build_frame(TELEMETRY, 1, SERIAL + 1, cloud_payload()),
            build_frame(TELEMETRY, 2, SERIAL, old),
            raw()[:40],
        )
        summary = sim.archive(stream, history=True)
        self.assertEqual(
            summary["counts"],
            dict(accepted=1, duplicate=1, other_device=1, historical=1, truncated=1),
        )
        self.assertEqual(summary["history"], [summary["latest"]])
        self.assertEqual(summary["latest"]["source"], "pcap")
        self.assertEqual(summary["age_s"], 20)
        self.assertNotIn(str(SERIAL), json.dumps(summary))

    def test_invalid_or_incomplete_capture(self):
        for data in (
            b"",
            self.capture(raw()).getvalue()[:-1],
            self.capture().getvalue() + bytes(3),
            self.capture().getvalue() + struct.pack("<IIII", 1, 0, 2**30, 2**30),
        ):
            with self.assertRaises(ValueError):
                sim.archive(io.BytesIO(data))

    def test_unrelated_capture(self):
        self.assertIsNone(sim.archive(self.capture(b"unrelated"))["latest"])
