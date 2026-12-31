import struct
import unittest

from eachenergy import BASE_SELECTORS, QUERY_GROUPS, QUERY_DATA_LENGTHS, extract_query_response
from mqtt_publisher import MqttConfig, MqttPublisher, EXTENDED_SENSORS
from telemetry import TelemetryStore
from test_electrical_queries import outer_response, native_response


def decode(selector, data):
    return extract_query_response(outer_response(native_response(selector, data)), selector)


class ExtendedTests(unittest.TestCase):
    def test_energy(self):
        v = decode(3, bytes.fromhex("00000000000800000000000003030000000000000a490002179a"))
        self.assertEqual(v, dict(dci=0, grid_export_today=0.008, grid_export_total=0.771,
                                 pv_energy_today=2.633, pv_energy_total=137.114))
        self.assertEqual(decode(10, bytes(36) + struct.pack(">iII", 2480, 3326, 307714)),
                         dict(grid_import_power=248, grid_import_today=3.326, grid_import_total=307.714))

    def test_battery(self):
        v = decode(176, bytes.fromhex("000300ff") + bytes(22))
        self.assertEqual(v["battery_state"], "idle")
        self.assertIsNone(v["battery_soc"])
        self.assertIsNone(v["battery_temperature"])
        v = decode(176, struct.pack(">HHHhhH6xH", 2, 72, 51, -50, -32, 90, 99))
        self.assertEqual((v["battery_soc"], v["battery_soh"], v["battery_current"],
                          v["battery_temperature"], v["battery_cycles"]), (72, 99, -3.2, -5, 90))
        v = decode(177, struct.pack(">iIIII", -410, 125, 45, 1932, 414))
        self.assertEqual(v, dict(battery_power=-410, battery_charge_today=.125,
                                 battery_discharge_today=.045, battery_charge_total=1.932,
                                 battery_discharge_total=.414))

    def test_device_and_discovery(self):
        data = b"EACHENERGY".ljust(16) + b"PHS6K-M1".ljust(16) + b"TEST".ljust(16)
        v = decode(1, data + bytes.fromhex("e10b1b0007000c177002"))
        self.assertEqual((v["inverter_model"], v["rated_power"], v["firmware_raw"],
                          v["pv_count"]), ("PHS6K-M1", 6000, "0b1b", 2))
        store = TelemetryStore(QUERY_GROUPS)
        publisher = MqttPublisher(store, 123, MqttConfig("localhost"))
        configs = dict(publisher.discovery_messages())
        self.assertEqual(len(configs), 156)
        self.assertEqual(len({x["unique_id"] for x in configs.values()}), len(configs))
        for sensor in EXTENDED_SENSORS:
            selector = next(k for k, name in QUERY_GROUPS.items() if name == sensor.group)
            self.assertIn(sensor.key, decode(selector, bytes(max(56, QUERY_DATA_LENGTHS[selector]))))

    def test_short_responses(self):
        for selector in set(QUERY_GROUPS) - set(BASE_SELECTORS):
            with self.assertRaisesRegex(ValueError, "Incomplete"):
                decode(selector, bytes(QUERY_DATA_LENGTHS[selector]-1))

    def test_single_phase_backup_and_hardware(self):
        v = decode(0xB3, bytes.fromhex("00000000000000000000000000140000"))
        self.assertEqual(v["storage_warning_code"], 0x14)
        v = decode(0xB3, struct.pack(">HHHIIH", 2303, 5001, 150, 300, 32, 0))
        self.assertEqual((v["backup_voltage"], v["backup_frequency"], v["backup_current"],
                          v["backup_power"]), (230.3, 50.01, 1.5, 300))
        v = decode(0xD1, bytes.fromhex("3343542e32305f3332410000000000000003ffff0001000000000000001b00000000"))
        self.assertEqual((v["power_hardware"], v["backup_type"], v["bus_raw"]), ("3CT.20_32A", "EPS", 27))
        self.assertIsNone(v["control_hardware_raw"])
        self.assertEqual(v["secondary_warning"], 0)

    def test_signed_power_and_cell_sentinels(self):
        v = decode(7, struct.pack(">IIiIi", 5001, 4450, -170, 0, -2250))
        self.assertEqual((v["ac_apparent_power"], v["ac_reactive_power"],
                          v["actual_export_power"]), (500.1, -17, -225))
        self.assertIsNone(decode(0xB6, bytes(22))["cell_voltage_min"])
        v = decode(0xB6, struct.pack(">10H2B", 3290, 3252, 1, 5, 300, 290, 1, 2, 3, 4, 0, 0))
        self.assertEqual((v["cell_voltage_min"], v["cluster_count"]), (3.252, 2))

    def test_battery_info_and_limits(self):
        v = decode(0xB2, bytes(14) + b"EACH_ENERGY".ljust(16))
        self.assertIsNone(v["battery_capacity"])
        self.assertEqual(v["battery_vendor"], "EACH_ENERGY")
        v = decode(8, bytes(48) + struct.pack(">4H", 10, 20, 50, 60))
        self.assertEqual((v["bms_discharge_limit"], v["inverter_charge_limit"]), (20, 50))
        self.assertNotIn("inverter_charge_limit", decode(8, bytes(48)))


class ScheduleTests(unittest.IsolatedAsyncioTestCase):
    async def test_group_intervals_and_battery_recovery(self):
        from unittest.mock import AsyncMock, patch
        from poller import NativePoller
        client = AsyncMock()
        voltage = None
        client.read_query.side_effect = lambda s: {"battery_voltage": voltage} if s == 176 else {"value": 0}
        poller = NativePoller(client, selectors=(9, 3, 176, 177, 182, 1))
        for now, expected in [(0, [9, 3, 176, 177, 182, 1]), (30, [9]),
                              (120, [9, 3, 176, 177]), (150, [9, 176, 177]),
                              (300, [9, 3, 176, 177])]:
            if now == 120:
                voltage = 50
            with patch("poller.time.monotonic", return_value=now):
                await poller.poll_once(due_only=True)
            self.assertEqual([call.args[0] for call in client.read_query.await_args_list], expected)
            client.read_query.reset_mock()

    async def test_equipment_and_daily_groups_at_startup_and_deadlines(self):
        from unittest.mock import AsyncMock, patch
        from poller import NativePoller

        client = AsyncMock()
        client.read_query.return_value = {"value": 1}
        selectors = [0x05, 0x01, 0xB2, 0xB6]
        poller = NativePoller(client, selectors=selectors)
        for elapsed, expected in (
            (0, selectors), (1799, []), (1800, [0x05]), (3600, [0x05]),
            (84600, [0x05]), (86399, []), (86400, selectors), (86430, []),
        ):
            with self.subTest(elapsed=elapsed), patch("poller.time.monotonic", return_value=123 + elapsed):
                await poller.poll_once(due_only=True)
                self.assertEqual([c.args[0] for c in client.read_query.await_args_list], expected)
                client.read_query.reset_mock()

    async def test_failed_daily_read_retries_next_cycle_and_preserves_sample(self):
        from unittest.mock import AsyncMock, patch
        from poller import NativePoller

        client = AsyncMock()
        client.read_query.side_effect = [{"value": 1}, None, {"value": 2}]
        poller = NativePoller(client, selectors=(0xB6,))
        group = poller.groups[0xB6]
        with patch("poller.time.monotonic", return_value=0):
            self.assertTrue(await poller.poll_once(due_only=True))
        with patch("poller.time.monotonic", return_value=86400):
            self.assertFalse(await poller.poll_once(due_only=True))
            self.assertEqual(group.value, {"value": 1})
            self.assertEqual(group.data_age, 86400)
        with patch("poller.time.monotonic", return_value=86430):
            self.assertTrue(await poller.poll_once(due_only=True))
            self.assertEqual(group.value, {"value": 2})
            self.assertEqual(group.next_poll_monotonic, 86430 + 86400)

    async def test_first_hour_request_budget(self):
        from collections import Counter
        from unittest.mock import patch
        from poller import NativePoller

        for voltage, expected in ((None, 1085), (50, 1265)):
            calls = Counter()

            class Client:
                async def read_query(self, selector):
                    calls[selector] += 1
                    return {"battery_voltage": voltage} if selector == 176 else {"value": 0}

            poller = NativePoller(Client(), selectors=QUERY_GROUPS)
            for now in range(0, 3600, 30):
                with patch("poller.time.monotonic", return_value=now):
                    await poller.poll_once(due_only=True)
            self.assertEqual(sum(calls.values()), expected)
            self.assertEqual((calls[1], calls[0xB2], calls[0xB6], calls[5], calls[3], calls[6]),
                             (1, 1, 1, 2, 30, 120))

    async def test_native_schedule_does_not_drift_or_catch_up_after_stall(self):
        from unittest.mock import AsyncMock, patch
        from poller import NativePoller
        client = AsyncMock()
        client.read_query.return_value = {"value": 0}
        poller = NativePoller(client, selectors=(9, 3))
        for now in (0, 30.03, 60.02, 90.01, 120.0):
            with patch("poller.time.monotonic", return_value=now):
                await poller.poll_once(due_only=True)
        self.assertEqual(poller.groups[9].successful_reads, 5)
        self.assertEqual(poller.groups[3].successful_reads, 2)
        self.assertEqual(poller.groups[9].next_poll_monotonic, 150)
        with patch("poller.time.monotonic", return_value=900):
            await poller.poll_once(due_only=True)
        self.assertEqual(poller.groups[9].next_poll_monotonic, 930)
