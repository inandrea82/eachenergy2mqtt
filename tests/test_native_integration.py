import asyncio
import unittest

from test_eachenergy import SOLARMAN_RESPONSE
import test_bridge
import test_diagnostics

from solarman import parse_frame, build_frame
from transactions import TransactionState


class NativeBridgeTests(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self):
        self.base = test_bridge.BridgeTests()
        await self.base.asyncSetUp()

        self.bridge = self.base.bridge
        self.writer = self.base.writer
        self.future = self.base.future
        self.sequence = 187

        self.base.transaction.request = {
            "protocol": "eachenergy",
            "parameter": 0x00EB,
        }

        self.bridge.pending["request"] = (
            self.base.transaction.request
        )

    async def asyncTearDown(self):
        await self.base.asyncTearDown()

    def response(self, sequence=None, payload=None):
        frame = parse_frame(SOLARMAN_RESPONSE)

        return parse_frame(
            build_frame(
                frame["control"],
                (
                    0x0E00 | self.sequence
                    if sequence is None else sequence
                ),
                frame["serial"],
                frame["payload"] if payload is None else payload
            )
        )

    async def test_native_response_isolated(self):
        frame = self.response()

        self.assertTrue(
            self.bridge.intercept(frame, self.writer)
        )

        self.assertTrue(self.future.done())
        self.assertEqual(self.future.result(), frame)

        self.assertEqual(
            self.base.transaction.state,
            TransactionState.COMPLETED
        )

    async def test_native_duplicate_isolated(self):
        frame = self.response()

        self.assertTrue(
            self.bridge.intercept(frame, self.writer)
        )

        self.assertTrue(
            self.bridge.intercept(frame, self.writer)
        )

    async def test_native_late_response_isolated(self):
        self.bridge.transactions.expire(
            self.writer, self.sequence
        )

        self.bridge.pending = None

        self.assertTrue(
            self.bridge.intercept(
                self.response(), self.writer
            )
        )

        self.assertFalse(self.future.done())

    async def test_native_cloud_response_not_intercepted(self):
        self.assertFalse(
            self.bridge.intercept(
                self.response(sequence=0x0E08),
                self.writer
            )
        )

    async def test_native_invalid_crc(self):
        payload = bytearray(self.response()["payload"])
        payload[-1] ^= 1

        self.assertTrue(
            self.bridge.intercept(
                self.response(payload=bytes(payload)),
                self.writer
            )
        )

        self.assertFalse(self.future.done())

    async def test_native_short_response(self):
        payload = bytes(14) + b"\x05\x00"

        self.assertTrue(
            self.bridge.intercept(
                self.response(payload=payload),
                self.writer
            )
        )

        self.assertFalse(self.future.done())

    async def test_native_other_session(self):
        self.assertFalse(
            self.bridge.intercept(
                self.response(), object()
            )
        )


class FakeNativeBridge:

    def __init__(self):
        self.calls = []
        self.mode = "valid"

    async def execute_eco(
        self, expected_writer=None, timeout=None
    ):
        self.calls.append(expected_writer)

        if self.mode == "disconnect":
            raise ConnectionError("Disconnected")

        if self.mode == "timeout":
            raise asyncio.TimeoutError()

        return SOLARMAN_RESPONSE


class NativeDiagnosticsTests(
    unittest.IsolatedAsyncioTestCase
):

    def setUp(self):
        self.base = test_diagnostics.DiagnosticsTests()
        self.base.setUp()

        self.diag = self.base.diag
        self.writer = self.base.writer
        self.diag.mode = "eachenergy"

        self.bridge = FakeNativeBridge()
        self.base.proxy.bridge = self.bridge

    async def asyncTearDown(self):
        await self.base.asyncTearDown()

    async def test_native_success(self):
        self.base.push()
        await self.diag.tasks[self.writer]

        self.assertTrue(self.diag.native_complete)
        self.assertEqual(len(self.bridge.calls), 1)
        self.assertEqual(
            self.diag.stats(self.writer).valid, 1
        )

    async def test_native_not_repeated(self):
        self.base.push()
        await self.diag.tasks[self.writer]

        self.base.push()

        self.assertEqual(len(self.bridge.calls), 1)

    async def test_native_disconnect_retry_allowed(self):
        self.bridge.mode = "disconnect"

        self.base.push()
        await self.diag.tasks[self.writer]

        self.assertFalse(self.diag.native_complete)

    async def test_native_timeout(self):
        self.bridge.mode = "timeout"

        self.base.push()
        await self.diag.tasks[self.writer]

        self.assertTrue(self.diag.native_complete)

        self.assertEqual(
            self.diag.stats(self.writer).timeouts, 1
        )

    async def test_passive_mode(self):
        self.diag.mode = "passive"

        self.base.push()

        self.assertEqual(self.diag.tasks, {})
        self.assertEqual(self.bridge.calls, [])

        self.assertEqual(
            self.diag.stats(self.writer).acknowledgements,
            1
        )


# Avoid rediscovering imported test classes.
