"""Exercise application wiring without a logger, LAN broker or TCP listeners."""

import asyncio
import json
import unittest
from contextlib import asynccontextmanager
from datetime import timedelta
from itertools import product
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

with patch("logging.basicConfig"):
    import main
from eachenergy import QUERY_GROUPS
from mqtt_publisher import MqttPublisher
from poller import NativePoller
from solarman import build_frame
from telemetry import TelemetryStore
from test_cloud_telemetry import EXPECTED, MEASURED, SERIAL, cloud_payload
from test_mqtt import FakeMqtt, until
from test_poller import GroupClient


class FakeServer:
    def __init__(self, handler):
        self.handler = handler
        self.started = asyncio.Event()
        self.closed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        self.closed = True

    async def serve_forever(self):
        self.started.set()
        await asyncio.Future()


class RecordingWriter:
    def __init__(self):
        self.data = []

    def write(self, data):
        self.data.append(bytes(data))

    async def drain(self):
        await asyncio.sleep(0)

    def is_closing(self):
        return False


class ApplicationTests(unittest.IsolatedAsyncioTestCase):
    @asynccontextmanager
    async def runtime(self, **overrides):
        env = {
            "LISTEN_HOST": "127.0.0.1", "LISTEN_PORT": "10000",
            "MODBUS_HOST": "127.0.0.1", "MODBUS_PORT": "8899",
            "LOGGER_IP": "192.0.2.10", "LOGGER_SERIAL": str(SERIAL),
            "CLOUD_HOST": "cloud.example", "CLOUD_PORT": "10000",
            "NATIVE_POLLING_ENABLED": "false",
            "CLOUD_TELEMETRY_ENABLED": "true",
            "MQTT_ENABLED": "true", "MQTT_HOST": "broker.example",
            "MQTT_UPDATE_INTERVAL": "0.01", "MQTT_RECONNECT_DELAY": "0.01",
            **overrides,
        }
        servers, stores, pollers, publishers = [], [], [], []
        client = FakeMqtt()
        native = GroupClient()
        for selector in QUERY_GROUPS:
            native.results.setdefault(selector, {})
        native.host, native.port = "192.0.2.10", 8899

        async def serve(handler, host, port):
            server = FakeServer(handler)
            servers.append(server)
            return server

        def make_store(*args, **kwargs):
            store = TelemetryStore(*args, **kwargs)
            stores.append(store)
            return store

        def make_poller(*args, **kwargs):
            poller = NativePoller(*args, **kwargs)
            pollers.append(poller)
            return poller

        def make_publisher(*args, **kwargs):
            publisher = MqttPublisher(*args, **kwargs, client_factory=lambda: client)
            publishers.append(publisher)
            return publisher

        native_factory = Mock(return_value=native)
        with (
            patch.dict("os.environ", env, clear=True),
            patch("main.asyncio.start_server", new=AsyncMock(side_effect=serve)),
            patch("main.asyncio.open_connection", new=AsyncMock(
                side_effect=AssertionError("Unexpected real TCP connection"))) as connect,
            patch("main.TelemetryStore", side_effect=make_store),
            patch("main.NativeClient", native_factory),
            patch("main.NativePoller", side_effect=make_poller),
            patch("main.MqttPublisher", side_effect=make_publisher),
        ):
            task = asyncio.create_task(main.main())
            try:
                await until(lambda: task.done() or (
                    len(servers) == 2 and all(s.started.is_set() for s in servers)))
                if task.done():
                    task.result()
                    self.fail("Application stopped before cancellation")
                yield SimpleNamespace(
                    proxy=servers[0].handler.__self__, store=stores[0],
                    native=native, native_factory=native_factory, connect=connect,
                    client=client, pollers=pollers, publishers=publishers, task=task,
                )
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            self.assertTrue(all(s.closed for s in servers))
            connect.assert_not_called()

    async def forward(self, runtime, measured=MEASURED, *, history=False, watts=None):
        payload = cloud_payload(measured)
        if history:
            payload[0] = 0x81
        if watts is not None:
            payload[449:453] = int(watts * 10).to_bytes(4, "big", signed=True)
        raw = build_frame(0x4210, 7, SERIAL, payload)
        reader = asyncio.StreamReader()
        reader.feed_data(raw[:19])
        reader.feed_data(raw[19:])
        reader.feed_eof()
        cloud, logger = RecordingWriter(), RecordingWriter()
        await runtime.proxy.relay(reader, cloud, "LOGGER -> CLOUD", logger)
        self.assertEqual(cloud.data, [raw])
        self.assertEqual(logger.data, [])

    def states(self, runtime):
        return [(topic, json.loads(payload), options)
                for topic, payload, options in runtime.client.published
                if topic.endswith("/state")]

    async def test_local_simulator_is_opt_in_and_requires_polling(self):
        for native, enabled in ((True, False), (False, True), (True, True)):
            with self.subTest(native=native, enabled=enabled), patch(
                "main.simulator_sender.run", new_callable=AsyncMock
            ) as send:
                flags = {"NATIVE_POLLING_ENABLED": str(native)}
                if enabled:
                    flags["LOCAL_SIMULATOR_ENABLED"] = "true"
                async with self.runtime(**flags) as runtime:
                    if native and enabled:
                        await until(lambda: send.await_count == 1)
                        send.assert_awaited_once_with(runtime.store)
                    else:
                        send.assert_not_called()

    async def test_native_cloud_and_mqtt_flags_are_independent(self):
        for native, cloud, mqtt in product((False, True), repeat=3):
            with self.subTest(native=native, cloud=cloud, mqtt=mqtt):
                async with self.runtime(
                    NATIVE_POLLING_ENABLED=str(native).lower(),
                    CLOUD_TELEMETRY_ENABLED=str(cloud).lower(),
                    MQTT_ENABLED=str(mqtt).lower(),
                ) as runtime:
                    self.assertEqual(runtime.native_factory.called, native)
                    self.assertEqual(bool(runtime.pollers), native)
                    self.assertEqual(runtime.proxy.telemetry_observer is not None, cloud)
                    self.assertEqual(bool(runtime.publishers), mqtt)
                    if native:
                        await until(lambda: len(runtime.native.selectors) == len(QUERY_GROUPS))
                        self.assertEqual(runtime.native.selectors, list(QUERY_GROUPS))
                        self.assertIs(runtime.pollers[0].store, runtime.store)
                    else:
                        runtime.native_factory.assert_not_called()
                        self.assertEqual(runtime.native.selectors, [])
                    if mqtt:
                        await until(lambda: any(t.endswith("/availability") and p == "online"
                                                for t, p, _ in runtime.client.published))
                        self.assertIs(runtime.publishers[0].store, runtime.store)
                    else:
                        self.assertEqual(runtime.client.published, [])

    async def test_passive_push_reaches_mqtt_without_constructing_a_native_client(self):
        async with self.runtime() as runtime:
            await self.forward(runtime)
            await until(lambda: len(self.states(runtime)) == 5)
            runtime.native_factory.assert_not_called()
            self.assertEqual(runtime.native.selectors, [])
            self.assertIsInstance(runtime.store, TelemetryStore)
            for topic, data, options in self.states(runtime):
                name = topic.split("/")[-2]
                selector = next(s for s, n in QUERY_GROUPS.items() if n == name)
                self.assertEqual(data["values"], EXPECTED[selector])
                self.assertEqual(data["source"], "cloud")
                self.assertEqual(data["last_success"], MEASURED.isoformat())
                self.assertGreater(data["received_at"], data["last_success"])
                self.assertEqual(options["qos"], 1)
                self.assertTrue(options["retain"])
            publisher = runtime.publishers[0]
            diagnostics = [json.loads(p) for t, p, _ in runtime.client.published
                           if t == publisher.base + "/diagnostics"]
            self.assertEqual(diagnostics[-1]["last_reading"], MEASURED.isoformat())
            self.assertEqual(diagnostics[-1]["source"], "cloud")

    async def test_passive_history_duplicate_and_older_pushes_preserve_last_valid_values(self):
        async with self.runtime() as runtime:
            await self.forward(runtime)
            await until(lambda: len(self.states(runtime)) == 5)
            newer = MEASURED + timedelta(seconds=30)
            await self.forward(runtime, newer, watts=3000)
            await until(lambda: len(self.states(runtime)) == 10)
            runtime.client.published.clear()
            await self.forward(runtime, newer, watts=9999)
            await self.forward(runtime, MEASURED, watts=9999)
            await self.forward(runtime, newer + timedelta(seconds=30), history=True, watts=9999)
            consumer = runtime.proxy.telemetry_observer.__self__
            await until(lambda: consumer.accepted == 4)
            await runtime.publishers[0].publish_snapshot(runtime.client)
            self.assertEqual(self.states(runtime), [])
            self.assertEqual(runtime.store.groups[8].value["load_power"], 3000)
            self.assertEqual(runtime.store.last_reading, newer)
            self.assertFalse(runtime.task.done())

    async def test_passive_staleness_changes_only_logger_status_and_keeps_measurements(self):
        async with self.runtime() as runtime:
            await self.forward(runtime)
            await until(lambda: len(self.states(runtime)) == 5)
            stamp = runtime.store.last_reading
            runtime.store.last_cloud_contact_monotonic -= 61
            runtime.client.published.clear()
            publisher = runtime.publishers[0]
            await publisher.publish_snapshot(runtime.client)
            self.assertIn((publisher.logger_status_topic, "offline"),
                          [(t, p) for t, p, _ in runtime.client.published])
            self.assertEqual(self.states(runtime), [])
            self.assertFalse(any(t == publisher.availability_topic
                                 for t, _, _ in runtime.client.published))
            self.assertEqual(runtime.store.last_reading, stamp)
            self.assertEqual(runtime.store.groups[8].value, EXPECTED[8])
            runtime.native_factory.assert_not_called()

    async def test_passive_mode_ignores_invalid_unused_native_configuration(self):
        async with self.runtime(
            NATIVE_PORT="unused", NATIVE_POLL_INTERVAL="unused",
            NATIVE_REQUEST_TIMEOUT="unused", NATIVE_SUMMARY_INTERVAL="unused",
        ) as runtime:
            await self.forward(runtime)
            await until(lambda: len(self.states(runtime)) == 5)
            runtime.native_factory.assert_not_called()

    async def test_mqtt_without_any_source_starts_with_unknown_measurements(self):
        async with self.runtime(CLOUD_TELEMETRY_ENABLED="false") as runtime:
            await until(lambda: any(t.endswith("/availability") and p == "online"
                                    for t, p, _ in runtime.client.published))
            self.assertEqual(self.states(runtime), [])
            configs = [json.loads(p) for t, p, _ in runtime.client.published if t.endswith("/config")]
            self.assertEqual(len(configs), 31)
            self.assertTrue(all("expire_after" not in c for c in configs))
            self.assertIsNone(runtime.store.last_reading)

    async def test_mqtt_disabled_does_not_disable_passive_collection(self):
        async with self.runtime(MQTT_ENABLED="false") as runtime:
            await self.forward(runtime)
            await until(lambda: runtime.store.last_reading is not None)
            self.assertEqual(runtime.store.last_reading, MEASURED)
            self.assertEqual(runtime.client.published, [])
            runtime.native_factory.assert_not_called()

    async def test_invalid_mqtt_configuration_does_not_disable_passive_collection(self):
        with self.assertLogs("main", level="ERROR") as logs:
            async with self.runtime(MQTT_HOST="mqtt://private:secret@broker") as runtime:
                await self.forward(runtime)
                await until(lambda: runtime.store.last_reading is not None)
                self.assertEqual(runtime.publishers, [])
                self.assertFalse(runtime.task.done())
        self.assertNotIn("secret", " ".join(logs.output))

    async def test_invalid_cloud_timezone_does_not_disable_mqtt_or_enable_polling(self):
        with self.assertLogs("main", level="ERROR"):
            async with self.runtime(CLOUD_TELEMETRY_TIMEZONE="Not/A_Timezone") as runtime:
                self.assertIsNone(runtime.proxy.telemetry_observer)
                await until(lambda: bool(runtime.client.published))
                runtime.native_factory.assert_not_called()
                self.assertFalse(runtime.task.done())


if __name__ == "__main__":
    unittest.main()
