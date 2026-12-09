import asyncio
import unittest
from types import SimpleNamespace

from bridge import ModbusBridge
from solarman import (
    build_frame,
    parse_frame,
    modbus_crc
)


class BridgeTests(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self):

        self.serial = 3523724287
        self.writer = object()

        self.proxy = SimpleNamespace(
            serial=self.serial
        )

        self.bridge = ModbusBridge(self.proxy)

        self.request = {
            "slave": 1,
            "function": 3,
            "address": 0,
            "count": 1
        }

        self.transaction = self.bridge.transactions.reserve(
            self.writer, 187, self.request
        )

        self.future = asyncio.get_running_loop().create_future()

        self.bridge.pending = {
            "future": self.future,
            "sequence": 187,
            "request": self.request,
            "writer": self.writer
        }

    async def asyncTearDown(self):

        if not self.future.done():
            self.future.cancel()

    def frame(self, control=0x1510,
              sequence=187, payload=None,
              serial=None):

        if payload is None:
            payload = bytes.fromhex(
                "02 01 7e 23 00 00 0b 01 "
                "00 00 7a 8e 16 6b 05 00"
            )

        return parse_frame(
            build_frame(
                control,
                sequence,
                self.serial if serial is None else serial,
                payload
            )
        )

    def test_unknown_local_response_isolated(self):

        self.assertTrue(
            self.bridge.intercept(
                self.frame(), self.writer
            )
        )

        self.assertFalse(self.future.done())

    def test_late_local_response_isolated(self):

        self.bridge.transactions.expire(
            self.writer, 187
        )

        self.bridge.pending = None

        self.assertTrue(
            self.bridge.intercept(
                self.frame(), self.writer
            )
        )

    def test_duplicate_response_isolated(self):

        self.bridge.transactions.complete(
            self.writer, 187
        )

        self.assertTrue(
            self.bridge.intercept(
                self.frame(), self.writer
            )
        )

    def test_telemetry_not_intercepted(self):

        self.assertFalse(
            self.bridge.intercept(
                self.frame(control=0x4210),
                self.writer
            )
        )

    def test_unrelated_sequence_not_intercepted(self):

        self.assertFalse(
            self.bridge.intercept(
                self.frame(sequence=188),
                self.writer
            )
        )

    def test_other_session_not_intercepted(self):

        self.assertFalse(
            self.bridge.intercept(
                self.frame(), object()
            )
        )

    def test_other_serial_not_intercepted(self):

        self.assertFalse(
            self.bridge.intercept(
                self.frame(serial=123456789),
                self.writer
            )
        )

    def test_valid_modbus_response(self):

        rtu = bytes.fromhex("01 03 02 12 34")
        rtu += modbus_crc(rtu)

        payload = b"\x02" + bytes(13) + rtu

        frame = self.frame(payload=payload)

        self.assertTrue(
            self.bridge.intercept(
                frame, self.writer
            )
        )

        self.assertTrue(self.future.done())
        self.assertEqual(self.future.result(), frame)

    def test_session_cleanup(self):

        self.bridge.remove_session(self.writer)

        self.assertTrue(self.future.done())

        with self.assertRaisesRegex(
            ConnectionError, "Logger disconnected"
        ):
            self.future.result()

        self.assertIsNone(
            self.bridge.transactions.lookup(
                self.writer, 187
            )
        )


if __name__ == "__main__":
    unittest.main()
