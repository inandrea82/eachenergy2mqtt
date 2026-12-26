import asyncio
import unittest
from unittest.mock import AsyncMock, patch

from native_client import NativeStats
from poller import NativePoller
from telemetry import TelemetryStore
from test_inverter_status import STATUS_READING
from test_electrical_queries import EXPECTED


class FakeClient:

    def __init__(self):

        self.result = dict(STATUS_READING)
        self.stats = NativeStats()
        self.connected = True
        self.closed = False
        self.status_reads = 0

    async def read_query(self, selector):
        assert selector == 0x02
        self.status_reads += 1
        return self.result

    async def close(self):

        self.closed = True
        self.connected = False


class NativePollerTests(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self):

        self.client = FakeClient()

        self.poller = NativePoller(
            self.client,
            interval=0.01,
            summary_interval=0.02,
            selectors=(0x02,),
        )

    async def test_initial_state(self):

        self.assertIsNone(self.poller.last_value)
        self.assertIsNone(self.poller.data_age)
        self.assertEqual(self.poller.cycles, 0)

    async def test_native_reads_update_an_independently_owned_store(self):
        store = TelemetryStore(selectors=(0x02,))
        poller = NativePoller(self.client, store=store)
        self.assertTrue(await poller.poll_once())
        self.assertEqual(store.groups[0x02].value, STATUS_READING)
        self.assertEqual(store.groups[0x02].source, "native")
        self.assertEqual(store.last_reading, poller.last_success)
        self.assertEqual(store.last_value, STATUS_READING)

    def test_shared_store_selection_cannot_be_overridden_by_poller(self):
        with self.assertRaises(ValueError):
            NativePoller(self.client, selectors=(0x02,), store=TelemetryStore())

    async def test_success(self):

        result = await self.poller.poll_once()

        self.assertTrue(result)
        self.assertEqual(self.poller.successful_cycles, 1)
        self.assertIsNotNone(self.poller.last_success)
        self.assertIsNotNone(self.poller.data_age)
        self.assertEqual(self.poller.last_value, STATUS_READING)
        self.assertEqual(self.client.status_reads, 1)

    async def test_failure(self):

        self.client.result = None

        result = await self.poller.poll_once()

        self.assertFalse(result)
        self.assertEqual(self.poller.failed_cycles, 1)
        self.assertEqual(self.poller.consecutive_failures, 1)

    async def test_preserve_last_valid_value(self):

        await self.poller.poll_once()

        previous_value = self.poller.last_value
        previous_timestamp = self.poller.last_success
        previous_monotonic = self.poller.last_success_monotonic

        self.client.result = None

        await self.poller.poll_once()

        self.assertEqual(
            self.poller.last_value,
            previous_value,
        )

        self.assertEqual(
            self.poller.last_success,
            previous_timestamp,
        )
        self.assertEqual(self.poller.last_success_monotonic, previous_monotonic)

    async def test_recovery(self):

        self.client.result = None

        await self.poller.poll_once()

        self.client.result = dict(STATUS_READING, state="ready", state_raw=0)

        await self.poller.poll_once()

        self.assertEqual(self.poller.consecutive_failures, 0)
        self.assertEqual(self.poller.successful_cycles, 1)
        self.assertEqual(self.poller.failed_cycles, 1)

    async def test_summary(self):

        await self.poller.poll_once()

        summary = self.poller.summary()

        self.assertEqual(summary["cycles"], 1)
        self.assertEqual(summary["successful_cycles"], 1)
        self.assertIn("client", summary)
        self.assertIn("data_age", summary)

    async def test_shutdown(self):

        task = asyncio.create_task(
            self.poller.run()
        )

        await asyncio.sleep(0.03)

        task.cancel()

        await asyncio.gather(
            task,
            return_exceptions=True,
        )

        self.assertTrue(self.client.closed)
        self.assertGreater(self.poller.cycles, 0)

    async def test_cycle_delay(self):
        for success, interval, elapsed, expected in (
            (False, 5, 20, 5),
            (False, 1, 0.1, 5),
            (False, 30, 20, 10),
            (True, 5, 20, 0),
            (True, 5, 2, 3),
        ):
            with self.subTest(success=success, interval=interval, elapsed=elapsed):
                client = FakeClient()
                poller = NativePoller(client, interval=interval)
                with (
                    patch.object(poller, "poll_once",
                                 new=AsyncMock(return_value=success)),
                    patch("poller.time") as clock,
                    patch("poller.asyncio.sleep",
                          new=AsyncMock(side_effect=asyncio.CancelledError)) as sleep,
                ):
                    clock.monotonic.side_effect = [0, 0, elapsed, elapsed]
                    with self.assertRaises(asyncio.CancelledError):
                        await poller.run()

                sleep.assert_awaited_once_with(expected)
                self.assertTrue(client.closed)


class GroupClient(FakeClient):

    def __init__(self):
        super().__init__()
        self.results = {2: dict(STATUS_READING), **{
            selector: dict(value) for selector, value in EXPECTED.items()
        }}
        self.selectors = []

    async def read_query(self, selector):
        self.selectors.append(selector)
        return self.results[selector]


class GroupPollerTests(unittest.IsolatedAsyncioTestCase):

    async def test_default_selection_reads_five_groups_sequentially(self):
        client = GroupClient()
        poller = NativePoller(client)
        self.assertEqual(poller.interval, 30)
        self.assertTrue(await poller.poll_once())
        self.assertEqual(client.selectors, [2, 0x34, 0x06, 9, 8])
        self.assertEqual(poller.successful_cycles, 1)
        self.assertEqual(poller.last_value["pv_power"], 870.1)
        self.assertEqual(poller.last_value["state_raw"], 1)
        summary = poller.summary()
        self.assertEqual(set(summary["groups"]), {"status", "pv", "ac", "grid", "load"})
        self.assertEqual(poller.last_success, min(
            group.last_success for group in poller.groups.values()
        ))
        for group in summary["groups"].values():
            self.assertEqual(group["successful_reads"], 1)
            self.assertEqual(group["failed_reads"], 0)
            self.assertIsNotNone(group["values"])
            self.assertIsNotNone(group["data_age"])
            self.assertIsNotNone(group["last_success"])

    async def test_partial_cycle_preserves_failed_values_and_oldest_freshness(self):
        client = GroupClient()
        poller = NativePoller(client)
        await poller.poll_once()
        pv = poller.groups[0x34]
        old_pv = pv.value
        old_success = pv.last_success
        old_monotonic = pv.last_success_monotonic
        client.results[0x34] = None
        client.results[9] = {"grid_power": -123.4, "grid_feed_power": 123.4}

        self.assertFalse(await poller.poll_once())
        self.assertIs(pv.value, old_pv)
        self.assertEqual(pv.last_success, old_success)
        self.assertEqual(pv.last_success_monotonic, old_monotonic)
        self.assertEqual(poller.last_value["pv_power"], 870.1)
        self.assertEqual(poller.last_value["grid_power"], -123.4)
        self.assertEqual(poller.last_success_monotonic, old_monotonic)
        self.assertEqual(poller.successful_cycles, 1)
        self.assertEqual(poller.failed_cycles, 1)
        self.assertEqual(poller.partial_cycles, 1)
        self.assertEqual(poller.consecutive_failures, 1)
        summary = poller.summary()
        self.assertGreater(summary["groups"]["pv"]["data_age"],
                           summary["groups"]["grid"]["data_age"])
        self.assertEqual(summary["groups"]["pv"]["consecutive_failures"], 1)

    async def test_missing_group_has_unknown_combined_freshness_until_recovery(self):
        client = GroupClient()
        client.results[0x34] = None
        poller = NativePoller(client)
        self.assertFalse(await poller.poll_once())
        self.assertIsNone(poller.data_age)
        self.assertIsNone(poller.last_success)
        self.assertNotIn("pv_power", poller.last_value)
        pv = poller.summary()["groups"]["pv"]
        self.assertIsNone(pv["values"])
        self.assertIsNone(pv["data_age"])
        self.assertIsNone(pv["last_success"])

        client.results[0x34] = dict(EXPECTED[0x34])
        self.assertTrue(await poller.poll_once())
        self.assertIsNotNone(poller.data_age)
        self.assertEqual(poller.groups[0x34].consecutive_failures, 0)
        self.assertEqual(poller.groups[0x34].failed_reads, 1)
        self.assertEqual(poller.groups[0x34].successful_reads, 1)

    async def test_failed_cycle_preserves_combined_values_and_timestamps(self):
        client = GroupClient()
        poller = NativePoller(client)
        await poller.poll_once()
        old_value = poller.last_value
        old_success = poller.last_success
        old_monotonic = poller.last_success_monotonic
        client.results = dict.fromkeys(client.results)
        self.assertFalse(await poller.poll_once())
        self.assertIs(poller.last_value, old_value)
        self.assertEqual(poller.last_success, old_success)
        self.assertEqual(poller.last_success_monotonic, old_monotonic)
        self.assertEqual(poller.partial_cycles, 0)
        self.assertTrue(all(g.failed_reads == 1 for g in poller.groups.values()))

    async def test_invalid_empty_duplicate_or_unselected_queries(self):
        for selectors in ((), (2, 2), (4,), (0x36,), (0xB4,)):
            with self.subTest(selectors=selectors):
                with self.assertRaises(ValueError):
                    NativePoller(GroupClient(), selectors=selectors)
