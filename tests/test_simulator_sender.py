import asyncio
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
import io
import json
import time
import unittest
from unittest.mock import Mock, patch

import simulator_sender as sender
from eachenergy import QUERY_GROUPS
from telemetry import TelemetryStore
from test_cloud_telemetry import EXPECTED
from tools import cloud_simulator as sim


def native():
    store = TelemetryStore(QUERY_GROUPS)
    for selector, values in EXPECTED.items():
        group = store.groups[selector]
        group.source = "native"
        group.value = dict(values, extra=5)
        group.last_success = datetime.now(timezone.utc)
        group.last_success_monotonic = time.monotonic()
    return store


class SenderTests(unittest.IsolatedAsyncioTestCase):
    def test_only_complete_fresh_native_groups(self):
        for field, value in [
            ("source", "cloud"),
            ("last_success", datetime.now(timezone.utc) - timedelta(seconds=61)),
            ("last_success_monotonic", time.monotonic() - 61),
            ("last_success", None),
            ("value", {"state": "warning"}),
        ]:
            with self.subTest(field=field):
                store = native()
                setattr(store.groups[2], field, value)
                self.assertIsNone(sender.snapshot(store))

    async def test_native_round_trip_and_duplicate(self):
        cloud = sim.Cloud()
        server = await asyncio.start_server(
            lambda r, w: sim.receive(r, w, cloud), "127.0.0.1", 0, limit=4096
        )
        data = sender.snapshot(native())
        async with server:
            scheme, host, port = sender.endpoint(
                f"tcp://127.0.0.1:{server.sockets[0].getsockname()[1]}"
            )
            with redirect_stdout(io.StringIO()):
                await sender.deliver(data, (host, port), sender.client_context(scheme))
                with self.assertRaises(ValueError):
                    await sender.deliver(
                        data, (host, port), sender.client_context(scheme)
                    )
        self.assertEqual(cloud.counts, {"accepted": 1, "duplicate": 1})
        sample = cloud.history[0]
        self.assertEqual(sample["source"], "native")
        self.assertEqual(
            sample["values"], {QUERY_GROUPS[k]: v for k, v in EXPECTED.items()}
        )
        self.assertEqual(sum(map(len, sample["values"].values())), 19)

    async def test_absent_receiver_preserves_store_and_scheduler(self):
        store = native()
        before = sender.snapshot(store)
        with patch(
            "simulator_sender.asyncio.open_connection",
            side_effect=ConnectionRefusedError,
        ) as connect, patch(
            "simulator_sender.asyncio.sleep", side_effect=asyncio.CancelledError
        ) as sleep, self.assertLogs(
            "simulator_sender", level="WARNING"
        ):
            with self.assertRaises(asyncio.CancelledError):
                await sender.run(store)
        connect.assert_awaited_once_with("127.0.0.1", 19050, limit=512, ssl=None)
        self.assertAlmostEqual(sleep.await_args.args[0], 300, delta=1)
        self.assertEqual(sender.snapshot(store), before)

    async def test_initial_wait_skips_network(self):
        with patch("simulator_sender.deliver") as deliver, patch(
            "simulator_sender.asyncio.sleep", side_effect=asyncio.CancelledError
        ) as sleep:
            with self.assertRaises(asyncio.CancelledError):
                await sender.run(TelemetryStore())
        deliver.assert_not_called()
        self.assertAlmostEqual(sleep.await_args.args[0], 5, delta=1)

    async def test_reject_ordinary_reply_close_connection(self):
        reader = asyncio.StreamReader()
        reader.feed_data(b'{"status":"accepted"}\n')
        writer = Mock(spec=asyncio.StreamWriter)
        with patch(
            "simulator_sender.asyncio.open_connection", return_value=(reader, writer)
        ):
            with self.assertRaises(ValueError):
                await sender.deliver(
                    sender.snapshot(native()), (sender.HOST, sender.PORT)
                )
        writer.close.assert_called_once()
        writer.wait_closed.assert_awaited_once()

    async def test_configurable_address_interval_and_duplicate_suppression(self):
        env = {
            "SIMULATOR_URL": "tcp://192.168.1.50:19200",
            "SIMULATOR_INTERVAL_SECONDS": "7",
        }
        with patch.dict("os.environ", env), patch.object(
            sender, "deliver"
        ) as deliver, patch(
            "simulator_sender.asyncio.sleep", side_effect=[None, asyncio.CancelledError]
        ) as sleep:
            with self.assertRaises(asyncio.CancelledError):
                await sender.run(native())
        self.assertEqual(deliver.await_count, 1)
        self.assertEqual(deliver.await_args.args[1], ("192.168.1.50", 19200))
        self.assertEqual(sleep.await_count, 2)
        for call in sleep.await_args_list:
            self.assertAlmostEqual(call.args[0], 7, delta=0.5)

    async def test_invalid_settings_stop_only_sender(self):
        for env in [
            {"SIMULATOR_INTERVAL_SECONDS": value} for value in ("0", "-1", "nan", "3.5")
        ] + [
            {"SIMULATOR_URL": url}
            for url in (
                "https://127.0.0.1:19050",
                "tcp://0.0.0.0:123",
                "tcp://192.168.1.50:0",
                "tcp://10.0.0.1:65536",
                "tcp://192.168.1.50:1/other",
                "tcp://8.8.8.8:19050",
                "tcp://user:passwd@192.168.1.50:1",
                "tcp://10.0.0.1",
            )
        ]:
            with self.subTest(env=env), patch.dict("os.environ", env), patch.object(
                sender, "deliver"
            ) as deliver, self.assertLogs("simulator_sender", level="ERROR"):
                await sender.run(native())
                deliver.assert_not_called()

    async def test_source_address_filter(self):
        cloud = sim.Cloud()
        reader = asyncio.StreamReader()
        writer = Mock(spec=asyncio.StreamWriter)
        writer.get_extra_info.return_value = ("192.168.1.11", 51000)
        await sim.receive(reader, writer, cloud, allowed_client="192.168.1.10")
        writer.close.assert_called_once()
        writer.write.assert_not_called()
        self.assertFalse(cloud.history)

    async def test_lan_accepts_only_simulator_json(self):
        cloud = sim.Cloud(period=45)
        reader = asyncio.StreamReader()
        writer = Mock(spec=asyncio.StreamWriter)
        writer.get_extra_info.return_value = ("192.168.1.10", 51000)
        reader.feed_data(sim.FRAME_HEADER)
        reader.feed_eof()
        with redirect_stdout(io.StringIO()):
            await sim.receive(reader, writer, cloud, allowed_client="192.168.1.10")
        self.assertEqual(cloud.counts["bad_header"], 1)
        reader = asyncio.StreamReader()
        reader.feed_data(
            sender.PREFIX + json.dumps(sender.snapshot(native())).encode() + b"\n"
        )
        reader.feed_eof()
        with redirect_stdout(io.StringIO()):
            await sim.receive(reader, writer, cloud, allowed_client="192.168.1.10")
        self.assertEqual(cloud.counts["accepted"], 1)
        self.assertFalse(cloud.state(cloud.latest + timedelta(seconds=105))["stale"])
        self.assertTrue(cloud.state(cloud.latest + timedelta(seconds=106))["stale"])
