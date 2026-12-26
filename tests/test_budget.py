import unittest

from proxy import SolarmanProxy
from bridge import ModbusBridge
from solarman import build_modbus_read, parse_frame


class FakeWriter:

    def __init__(self):
        self.data = []

    def is_closing(self):
        return False

    def write(self, data):
        self.data.append(data)

    async def drain(self):
        pass


class BudgetTests(unittest.IsolatedAsyncioTestCase):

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

        self.request = {
            "slave": 1,
            "function": 3,
            "address": 0,
            "count": 1
        }

    async def test_local_budget_exhaustion(self):

        for sequence in range(32):
            self.bridge.transactions.reserve(
                self.writer,
                sequence,
                self.request
            )

        with self.assertRaisesRegex(
            RuntimeError,
            "Local transaction budget exhausted"
        ):
            await self.bridge.execute(self.frame)

        self.assertEqual(self.writer.data, [])
        self.assertIsNone(self.bridge.pending)

    async def test_budget_reset_on_disconnect(self):

        for sequence in range(32):
            self.bridge.transactions.reserve(
                self.writer,
                sequence,
                self.request
            )

        self.bridge.remove_session(self.writer)

        self.assertEqual(
            self.bridge.transactions.reserved_sequences(
                self.writer
            ),
            set()
        )


if __name__ == "__main__":
    unittest.main()
