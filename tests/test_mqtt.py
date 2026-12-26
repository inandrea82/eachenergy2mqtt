import asyncio
import json
import time
import unittest
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import patch

from mqtt_publisher import MqttConfig, MqttPublisher
from poller import NativePoller
from test_poller import GroupClient


async def until(predicate):
    async def wait():
        while not predicate():
            await asyncio.sleep(0.001)
    await asyncio.wait_for(wait(), 3)


class FakeMqtt:
    def __init__(self):
        self.published = []
        self.subscribed = []
        self.incoming = asyncio.Queue()
        self.exited = False
        self.on_publish = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        self.exited = True

    async def publish(self, topic, payload, **options):
        self.published.append((topic, payload, options))
        if self.on_publish:
            self.on_publish(topic, payload)

    async def subscribe(self, topic, **options):
        self.subscribed.append(topic)

    @property
    def messages(self):
        async def messages():
            while True:
                message = await self.incoming.get()
                if isinstance(message, Exception):
                    raise message
                yield message
        return messages()


class MqttConfigurationTests(unittest.TestCase):
    def test_disabled_by_default(self):
        self.assertIsNone(MqttConfig.from_env({}))
        self.assertIsNone(MqttConfig.from_env({"MQTT_ENABLED": "false"}))

    def test_environment_credentials_are_not_in_repr(self):
        config = MqttConfig.from_env({
            "MQTT_ENABLED": "true", "MQTT_HOST": "broker",
            "MQTT_USERNAME": "secret-user", "MQTT_PASSWORD": "secret-password",
            "MQTT_PORT": "8883", "MQTT_TLS": "true",
        })
        self.assertEqual(config.username, "secret-user")
        self.assertEqual(config.password, "secret-password")
        self.assertEqual(config.port, 8883)
        self.assertTrue(config.tls)
        self.assertNotIn("secret", repr(config))

    def test_invalid_configuration_does_not_echo_environment_values(self):
        cases = (
            {"MQTT_HOST": ""}, {"MQTT_HOST": "mqtt://secret:password@broker"},
            {"MQTT_PORT": "secret-value"}, {"MQTT_PORT": "0"},
            {"MQTT_UPDATE_INTERVAL": "nan"}, {"MQTT_STALE_AFTER": "0"},
            {"MQTT_PASSWORD": "secret-value"}, {"MQTT_TLS": "secret-value"},
            {"MQTT_TOPIC_PREFIX": "bad/#"}, {"MQTT_DISCOVERY_PREFIX": "bad/+"},
        )
        for case in cases:
            with self.subTest(case=tuple(case)):
                with self.assertRaises(ValueError) as error:
                    MqttConfig.from_env({"MQTT_ENABLED": "true", "MQTT_HOST": "broker", **case})
                self.assertNotIn("secret", str(error.exception))

    def test_invalid_topic_prefixes(self):
        for prefix in ("", "/root", "root/", "root//child", "$SYS", "a\x00b", "a\nb"):
            with self.subTest(prefix=prefix):
                with self.assertRaises(ValueError):
                    MqttConfig("broker", topic_prefix=prefix)


class MqttPublisherTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.native = GroupClient()
        self.poller = NativePoller(self.native)
        self.config = MqttConfig("broker", update_interval=0.01,
                                 timeout=0.1, reconnect_delay=0.01)
        self.client = FakeMqtt()
        self.publisher = MqttPublisher(self.poller.store, 123456, self.config,
                                       client_factory=lambda: self.client)
        self.tasks = []

    async def asyncTearDown(self):
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)

    def messages(self, suffix):
        return [message for message in self.client.published if message[0].endswith(suffix)]

    def start(self):
        task = asyncio.create_task(self.publisher.run())
        self.tasks.append(task)
        return task

    def online(self):
        return any(topic == self.publisher.availability_topic and payload == "online"
                   for topic, payload, _ in self.client.published)

    def test_discovery_units_identity_and_no_command_topics(self):
        messages = list(self.publisher.discovery_messages())
        self.assertEqual(len(messages), 31)
        self.assertEqual(len({p["unique_id"] for _, p in messages}), 31)
        descriptors = {topic.split("/")[-2]: payload for topic, payload in messages}
        for topic, payload in messages:
            self.assertTrue(topic.startswith("homeassistant/sensor/eachenergy2mqtt_123456/"))
            self.assertEqual(payload["device"]["identifiers"], ["eachenergy2mqtt_123456"])
            self.assertFalse(any("command" in key for key in payload))
            self.assertEqual(payload["availability_mode"], "all")
            self.assertEqual(payload["availability"], [{"topic": self.publisher.availability_topic}])
            self.assertNotIn("expire_after", payload)
        self.assertEqual(descriptors["load_energy_total"]["state_class"], "total_increasing")
        self.assertEqual(descriptors["load_energy_today"]["unit_of_measurement"], "kWh")
        self.assertEqual(descriptors["ac_current"]["unit_of_measurement"], "A")
        self.assertEqual(descriptors["state"]["device_class"], "enum")
        self.assertIn("unknown", descriptors["state"]["options"])
        self.assertEqual(descriptors["logger_status"]["options"], ["online", "offline"])
        self.assertEqual(descriptors["logger_status"]["state_topic"], self.publisher.logger_status_topic)
        self.assertEqual(len(descriptors["pv_power"]["availability"]), 1)
        self.assertEqual(len(descriptors["pv_data_age"]["availability"]), 1)
        self.assertFalse(descriptors["pv_data_age"]["enabled_by_default"])
        self.assertNotIn("expire_after", descriptors["pv_last_success"])
        self.assertEqual(descriptors["pv_last_success"]["device_class"], "timestamp")

    def test_identity_survives_topic_prefix_change(self):
        other = MqttPublisher(self.poller.store, 123456,
                              replace(self.config, topic_prefix="another", discovery_prefix="ha"))
        self.assertEqual({p["unique_id"] for _, p in self.publisher.discovery_messages()},
                         {p["unique_id"] for _, p in other.discovery_messages()})
        self.assertTrue(all(topic.startswith("ha/sensor/") for topic, _ in other.discovery_messages()))

    async def test_real_client_adapter_has_retained_offline_will(self):
        import aiomqtt
        with patch.object(aiomqtt, "Client") as factory:
            self.publisher._make_client()
        kwargs = factory.call_args.kwargs
        self.assertEqual(kwargs["will"].topic, self.publisher.availability_topic)
        self.assertEqual(kwargs["will"].payload, "offline")
        self.assertEqual(kwargs["will"].qos, 1)
        self.assertTrue(kwargs["will"].retain)
        self.assertTrue(kwargs["clean_session"])
        self.assertEqual(kwargs["identifier"], "eachenergy2mqtt_123456")

    async def test_states_qos1_retained_and_no_republishing_unchanged_reading(self):
        await self.poller.poll_once()
        await self.publisher.publish_snapshot(self.client, force=True)
        states = self.messages("/state")
        self.assertEqual(len(states), 5)
        for _, payload, options in states:
            self.assertTrue(options["retain"])
            self.assertEqual(options["qos"], 1)
            self.assertIn("last_success", json.loads(payload))
        self.assertEqual(len(self.messages("/diagnostics")), 6)
        await self.publisher.publish_snapshot(self.client)
        self.assertEqual(len(self.messages("/state")), 5)

    async def test_stale_snapshot_preserves_values_and_timestamps_without_filling_missing_group(self):
        await self.poller.poll_once()
        for group in self.poller.groups.values():
            group.last_success_monotonic -= 61
        pv = self.poller.groups[0x34]
        pv.value = pv.last_success = pv.last_success_monotonic = None
        await self.publisher.publish_snapshot(self.client, force=True)
        self.assertEqual(len(self.messages("/state")), 4)
        self.assertFalse(any("/pv/" in topic for topic, _, _ in self.messages("/state")))
        for topic, payload, options in self.messages("/state"):
            name = topic.split("/")[-2]
            original = next(g for s, g in self.poller.groups.items()
                            if {2: "status", 0x34: "pv", 0x06: "ac", 9: "grid", 8: "load"}[s] == name)
            self.assertEqual(json.loads(payload), {
                "values": original.value, "last_success": original.last_success.isoformat(),
                "source": original.source, "received_at": original.received_at.isoformat(),
            })
            self.assertTrue(options["retain"])
        self.assertEqual(self.messages("/availability"), [])
        self.assertEqual(self.messages("/logger/status")[-1][1], "offline")
        diagnostics = {topic.split("/")[-2]: json.loads(payload)
                       for topic, payload, _ in self.messages("/diagnostics") if topic != self.publisher.base + "/diagnostics"}
        self.assertIsNone(diagnostics["pv"]["data_age"])
        self.assertIsNone(diagnostics["pv"]["last_valid_values"])
        self.assertGreaterEqual(diagnostics["load"]["data_age"], 61)
        self.assertEqual(diagnostics["load"]["last_valid_values"]["load_power"], 1040.1)

    async def test_partial_poll_updates_only_successful_group_states(self):
        await self.poller.poll_once()
        await self.publisher.publish_snapshot(self.client)
        old_version = self.poller.groups[0x34].last_success_monotonic
        self.native.results[0x34] = None
        await self.poller.poll_once()
        self.client.published.clear()
        await self.publisher.publish_snapshot(self.client)
        self.assertEqual(len(self.messages("/state")), 4)
        self.assertFalse(any("/pv/" in topic for topic, _, _ in self.messages("/state")))
        self.assertEqual(self.poller.groups[0x34].last_success_monotonic, old_version)

    async def test_global_last_reading_is_newest_success_and_never_renewed_by_failure_or_mqtt(self):
        configs = dict(self.publisher.discovery_messages())
        descriptor = configs[f"homeassistant/sensor/{self.publisher.device_id}/last_reading/config"]
        self.assertEqual(descriptor["device_class"], "timestamp")
        await self.publisher.publish_snapshot(self.client)
        def latest_timestamp():
            return json.loads(next(p for t, p, _ in reversed(self.client.published)
                                   if t == self.publisher.base + "/diagnostics"))["last_reading"]
        self.assertIsNone(latest_timestamp())
        await self.poller.poll_once()
        await self.publisher.publish_snapshot(self.client)
        stamp = latest_timestamp()
        self.assertEqual(stamp, max(g.last_success for g in self.poller.groups.values()).isoformat())
        self.native.results = dict.fromkeys(self.native.results)
        await self.poller.poll_once()
        await self.publisher.publish_snapshot(self.client, force=True)
        self.assertEqual(latest_timestamp(), stamp)

    async def test_one_stale_group_does_not_hide_other_fresh_groups(self):
        await self.poller.poll_once()
        self.poller.groups[0x34].last_success_monotonic -= 61
        await self.publisher.publish_snapshot(self.client, force=True)
        states = self.messages("/state")
        self.assertEqual(len(states), 5)
        self.assertEqual(self.messages("/logger/status")[-1][1], "online")
        self.assertEqual(self.messages("/availability"), [])

    async def test_polling_during_publish_does_not_lose_newer_reading(self):
        await self.poller.poll_once()
        group = self.poller.groups[2]
        old_version = group.last_success_monotonic
        def finish_new_read(topic, payload):
            if topic.endswith("/status/state"):
                group.value = dict(group.value, state="fault", state_raw=3)
                group.last_success_monotonic = time.monotonic()
                self.client.on_publish = None
        self.client.on_publish = finish_new_read
        await self.publisher.publish_snapshot(self.client)
        self.assertEqual(self.publisher._sent_versions["status"], old_version)
        await self.publisher.publish_snapshot(self.client)
        status_messages = [json.loads(payload) for topic, payload, _ in self.messages("/state")
                           if "/status/" in topic]
        self.assertEqual([p["values"]["state_raw"] for p in status_messages], [1, 3])

    async def test_age_is_rechecked_after_slow_broker_publish(self):
        poller = NativePoller(self.native, selectors=(2,))
        await poller.poll_once()
        publisher = MqttPublisher(poller.store, 1, self.config)
        group = poller.groups[2]
        clock = SimpleNamespace(now=group.last_success_monotonic)
        def delayed_publish(topic, payload):
            if topic.endswith("/state"):
                clock.now += 61
        self.client.on_publish = delayed_publish
        with patch("mqtt_publisher.time", SimpleNamespace(monotonic=lambda: clock.now)):
            await publisher.publish_snapshot(self.client)
        self.assertEqual(self.messages("/logger/status")[-1][1], "offline")

    async def test_discovery_disabled_keeps_telemetry_enabled(self):
        publisher = MqttPublisher(self.poller.store, 1, replace(self.config, discovery_enabled=False))
        await publisher.publish_discovery(self.client)
        self.assertEqual(self.client.published, [])
        await self.poller.poll_once()
        await publisher.publish_snapshot(self.client)
        self.assertEqual(len(self.messages("/state")), 5)

    async def test_birth_republishes_discovery_and_last_valid_states(self):
        await self.poller.poll_once()
        self.start()
        await until(self.online)
        self.assertEqual(self.client.subscribed, ["homeassistant/status"])
        self.assertEqual(len(self.messages("/config")), 31)
        self.assertTrue(all(options["retain"] for _, _, options in self.messages("/config")))
        await self.client.incoming.put(SimpleNamespace(topic="homeassistant/status", payload=b"online"))
        await until(lambda: len(self.messages("/state")) == 10)
        self.assertEqual(len(self.messages("/config")), 62)

    async def test_missing_readings_remain_unknown_and_logger_offline_with_legacy_topics_removed(self):
        self.start()
        await until(self.online)
        self.assertEqual(self.messages("/state"), [])
        for topic, payload, _ in self.messages("/availability"):
            if topic != self.publisher.availability_topic:
                self.assertEqual(payload, "")
        self.assertEqual(self.messages("/logger/status")[-1][1], "offline")
        self.assertEqual(len(self.messages("/availability")), 7)

    async def test_home_assistant_birth_restores_stale_values_with_original_timestamp_and_logger_offline(self):
        await self.poller.poll_once()
        self.start()
        await until(self.online)
        for group in self.poller.groups.values():
            group.last_success_monotonic -= 61
        self.client.published.clear()
        await self.client.incoming.put(SimpleNamespace(topic="homeassistant/status", payload=b"online"))
        timestamps = {s: g.last_success.isoformat() for s, g in self.poller.groups.items()}
        await until(lambda: len(self.messages("/config")) == 31)
        await until(lambda: len(self.messages("/diagnostics")) >= 5)
        await until(lambda: self.messages("/logger/status"))
        self.assertEqual(len(self.messages("/state")), 5)
        self.assertTrue(all(json.loads(payload)["last_success"] in timestamps.values()
                            for _, payload, _ in self.messages("/state")))
        self.assertEqual(self.messages("/logger/status")[-1][1], "offline")
        self.assertFalse(any(payload == "offline" for _, payload, _ in self.messages("/availability")))

    async def test_staleness_is_checked_without_waiting_for_a_poll_cycle(self):
        await self.poller.poll_once()
        clock = SimpleNamespace(now=time.monotonic())
        with patch("mqtt_publisher.time", SimpleNamespace(monotonic=lambda: clock.now)):
            self.start()
            await until(self.online)
            self.client.published.clear()
            clock.now += 61
            await until(lambda: self.messages("/logger/status"))
            self.assertEqual(self.messages("/logger/status")[-1][1], "offline")
            self.assertEqual(self.messages("/availability"), [])
            self.assertEqual(self.messages("/state"), [])

    async def test_failed_cycles_keep_last_state_until_single_logger_status_recovers(self):
        await self.poller.poll_once()
        await self.publisher.publish_snapshot(self.client)
        self.assertEqual(self.messages("/logger/status")[-1][1], "online")
        original_values = {s: dict(g.value) for s, g in self.poller.groups.items()}
        original_timestamps = {s: g.last_success for s, g in self.poller.groups.items()}
        clock = SimpleNamespace(now=time.monotonic())
        fake_time = SimpleNamespace(monotonic=lambda: clock.now)
        with patch("mqtt_publisher.time", fake_time), patch("poller.time", fake_time):
            self.native.results = dict.fromkeys(self.native.results)
            await self.poller.poll_once()
            clock.now += 61
            self.client.published.clear()
            await self.publisher.publish_snapshot(self.client)
            # No failed poll republishes or clears retained measurement states.
            self.assertEqual(self.messages("/state"), [])
            self.assertEqual(self.messages("/availability"), [])
            self.assertEqual(self.messages("/logger/status")[-1][1], "offline")
            self.assertTrue(self.messages("/logger/status")[-1][2]["retain"])
            for selector, group in self.poller.groups.items():
                self.assertEqual(group.value, original_values[selector])
                self.assertEqual(group.last_success, original_timestamps[selector])
            # A single recovered group proves logger connectivity, even if the
            # other four groups still fail and preserve their previous values.
            self.native.results[9] = {"grid_power": 1200, "grid_feed_power": -1200}
            await self.poller.poll_once()
            await self.publisher.publish_snapshot(self.client)
            self.assertEqual(self.messages("/logger/status")[-1][1], "online")
            self.assertEqual(len(self.messages("/state")), 1)
            self.assertIn("/grid/", self.messages("/state")[0][0])

    async def test_broker_failure_is_retried_without_stopping_polling(self):
        calls = 0
        def client_factory():
            nonlocal calls
            calls += 1
            if calls == 1:
                raise OSError("private-password-must-not-be-logged")
            return self.client
        self.publisher.client_factory = client_factory
        with self.assertLogs("mqtt", level="WARNING") as logs:
            task = self.start()
            await until(self.online)
        self.assertGreaterEqual(calls, 2)
        self.assertFalse(task.done())
        self.assertTrue(await self.poller.poll_once())
        self.assertNotIn("private-password", " ".join(logs.output))

    async def test_publication_failure_reconnects_and_republishes_latest_snapshot(self):
        await self.poller.poll_once()
        self.start()
        await until(self.online)
        self.assertEqual(len(self.messages("/state")), 5)
        with self.assertLogs("mqtt", level="WARNING"):
            await self.client.incoming.put(OSError("broker lost"))
            await until(lambda: len(self.messages("/state")) == 10)
        self.assertGreaterEqual(len(self.client.subscribed), 2)

    async def test_clean_cancellation_sends_retained_offline_before_disconnect(self):
        task = self.start()
        await until(self.online)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        topic, payload, options = self.client.published[-1]
        self.assertEqual((topic, payload), (self.publisher.availability_topic, "offline"))
        self.assertTrue(options["retain"])
        self.assertTrue(self.client.exited)
