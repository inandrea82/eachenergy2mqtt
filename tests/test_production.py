import asyncio
import os
import unittest
from unittest.mock import patch

import production
from eachenergy import QUERY_DATA_LENGTHS, QUERY_GROUPS, build_solarman_query_read
from mqtt_publisher import MqttConfig, MqttPublisher
from solarman import build_frame
from test_electrical_queries import native_response


class ProductionTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, {
            "LOGGER_IP": "192.0.2.10", "LOGGER_SERIAL": "123456",
        }, clear=True))

    def test_single_profile_and_discovery(self):
        poller = production.make_poller()
        self.assertEqual(list(poller.groups), list(QUERY_GROUPS))
        self.assertEqual(len(poller.groups), 16)
        self.assertEqual(poller.interval, 30)
        self.assertEqual(poller.summary_interval, 300)
        publisher = MqttPublisher(poller.store, poller.client.serial, MqttConfig("localhost"))
        self.assertEqual(len(dict(publisher.discovery_messages())), 156)
        poller.groups[2].value = {"private": 999}
        with self.assertLogs("poller", level="INFO") as logs:
            poller.log_summary("SUMMARY")
        self.assertIn("cycles=0", logs.output[0])
        self.assertNotIn("private", str(logs.output))

    def test_slow_intervals_are_independent_of_fast_polling(self):
        custom = {"POLL_EQUIPMENT_INTERVAL": "900", "POLL_DAILY_INTERVAL": "43200"}
        for env, equipment, daily in (({}, 1800, 86400), (custom, 900, 43200)):
            with patch.dict(os.environ, env):
                poller = production.make_poller()
            self.assertEqual(poller.interval_for(0x05), equipment)
            for selector in (0x01, 0xB2, 0xB6):
                self.assertEqual(poller.interval_for(selector), daily)
            self.assertEqual(poller.interval_for(0x09), 30)
            self.assertEqual(poller.interval_for(0x03), 120)

    def test_invalid_config(self):
        for key, value in (("LOGGER_SERIAL", "0"), ("LOGGER_IP", " "),
                           ("NATIVE_PORT", "65536"), ("POLL_INTERVAL", "nan"),
                           ("POLL_EQUIPMENT_INTERVAL", "0"), ("POLL_DAILY_INTERVAL", "inf"),
                           ("LOG_SUMMARY_INTERVAL", "0")):
            with self.subTest(key=key), patch.dict(os.environ, {key: value}):
                with self.assertRaises(ValueError):
                    production.make_poller()

    async def test_writes_and_external_listeners_rejected_before_startup(self):
        for key, value in (("MODBUS_HOST", "0.0.0.0"), ("MODBUS_WRITE_ENABLED", "true"),
                           ("MODBUS_ENABLED", "maybe")):
            with self.subTest(key=key), patch.dict(os.environ, {key: value}), \
                    patch("production.asyncio.start_server") as listen:
                with self.assertRaises(ValueError):
                    await production.main()
                listen.assert_not_called()

    async def test_optional_tasks_share_store_without_proxy(self):
        os.environ.update(MODBUS_ENABLED="false", MQTT_ENABLED="true", MQTT_HOST="localhost")
        poller = production.make_poller()
        with patch("production.make_poller", return_value=poller), \
                patch.object(poller, "run") as run, \
                patch("production.MqttPublisher", autospec=True) as publisher, \
                patch("production.asyncio.start_server") as listen, \
                patch("simulator_sender.run") as send:
            await production.main()
            send.assert_not_called()
            run.assert_awaited_once()
            publisher.return_value.run.assert_awaited_once()
            self.assertIs(publisher.call_args.args[0], poller.store)
            os.environ["LOCAL_SIMULATOR_ENABLED"] = "true"
            await production.main()
            send.assert_awaited_once_with(poller.store)
            listen.assert_not_called()

    async def test_complete_native_cycle_and_clean_shutdown(self):
        accepted = asyncio.Queue()
        server = await asyncio.start_server(
            lambda r, w: accepted.put_nowait((r, w)), "127.0.0.1", 0,
        )
        os.environ.update(LOGGER_IP="127.0.0.1", MODBUS_ENABLED="false",
                          NATIVE_PORT=str(server.sockets[0].getsockname()[1]))
        poller = production.make_poller()
        with patch("production.make_poller", return_value=poller):
            task = asyncio.create_task(production.main())
            writer = None
            try:
                async with asyncio.timeout(3):
                    reader, writer = await accepted.get()
                    for seq, selector in enumerate(QUERY_GROUPS, 1):
                        expected = build_solarman_query_read(123456, seq, selector)
                        self.assertEqual(await reader.readexactly(len(expected)), expected)
                        data = bytes(QUERY_DATA_LENGTHS[selector])
                        payload = bytes(14) + native_response(selector, data)
                        writer.write(build_frame(0x1510, seq, 123456, payload))
                    while not poller.successful_cycles:
                        await asyncio.sleep(0.001)
                    self.assertTrue(all(g.source == "native" for g in poller.groups.values()))
                    self.assertIsNotNone(poller.data_age)
                    self.assertEqual(poller.client.stats.connections, 1)
                    self.assertEqual(poller.client.stats.valid, 16)
            finally:
                server.close()
                task.cancel()
                if writer is not None:
                    writer.close()
                    await writer.wait_closed()
                await asyncio.wait_for(server.wait_closed(), 2)
                with self.assertRaises(asyncio.CancelledError):
                    await asyncio.wait_for(task, 2)
            self.assertFalse(poller.client.connected)
