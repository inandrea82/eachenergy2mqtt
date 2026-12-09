import asyncio
import unittest

from proxy import SolarmanProxy
from bridge import ModbusBridge
from solarman import build_modbus_read, parse_frame


class FakeWriter:

    def __init__(self):
        self.sent = asyncio.Event()
        self.closing = False

    def write(self, data):
        self.sent.set()

    async def drain(self):
        pass

    def is_closing(self):
        return self.closing


class DisconnectTests(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self):

        self.serial = 3523724287

        self.proxy = SolarmanProxy(
            "192.168.10.168",
            self.serial,
            "access1.solarmanpv.com",
            10000
        )

        self.bridge = ModbusBridge(self.proxy)
        self.proxy.bridge = self.bridge

        self.writer = FakeWriter()

        self.proxy.select_logger = lambda: self.writer

        self.frame = parse_frame(
            build_modbus_read(
                self.serial, 100, 1, 3, 0, 1
            )
        )

    async def start_request(self):

        task = asyncio.create_task(
            self.bridge.execute(self.frame)
        )

        await asyncio.wait_for(
            self.writer.sent.wait(),
            timeout=1
        )

        return task

    async def test_disconnect_pending_request(self):

        task = await self.start_request()

        self.writer.closing = True
        self.bridge.remove_session(self.writer)

        with self.assertRaises(ConnectionError):
            await asyncio.wait_for(task, timeout=1)

        self.assertIsNone(self.bridge.pending)

        self.assertEqual(
            self.bridge.transactions.reserved_sequences(
                self.writer
            ),
            set()
        )

    async def test_other_session_disconnect(self):

        task = await self.start_request()

        try:
            self.bridge.remove_session(FakeWriter())

            self.assertFalse(task.done())

            self.assertFalse(
                self.bridge.pending["future"].done()
            )

        finally:
            self.bridge.remove_session(self.writer)

            with self.assertRaises(ConnectionError):
                await asyncio.wait_for(task, timeout=1)

    async def test_disconnect_without_pending_request(self):

        self.bridge.remove_session(self.writer)

        self.assertIsNone(self.bridge.pending)

    async def test_already_closed_logger(self):

        self.writer.closing = True

        with self.assertRaises(ConnectionError):
            await self.bridge.execute(self.frame)

        self.assertIsNone(self.bridge.pending)


if __name__ == "__main__":
    unittest.main()
