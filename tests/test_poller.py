import asyncio
import unittest

from native_client import NativeStats
from poller import NativePoller


class FakeClient:

    def __init__(self):

        self.result = [{"group": 1}]
        self.stats = NativeStats()
        self.connected = True
        self.closed = False

    async def read_eco(self):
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
        )

    async def test_initial_state(self):

        self.assertIsNone(self.poller.last_value)
        self.assertIsNone(self.poller.data_age)
        self.assertEqual(self.poller.cycles, 0)

    async def test_success(self):

        result = await self.poller.poll_once()

        self.assertTrue(result)
        self.assertEqual(self.poller.successful_cycles, 1)
        self.assertIsNotNone(self.poller.last_success)
        self.assertIsNotNone(self.poller.data_age)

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

    async def test_recovery(self):

        self.client.result = None

        await self.poller.poll_once()

        self.client.result = [{"group": 2}]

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
