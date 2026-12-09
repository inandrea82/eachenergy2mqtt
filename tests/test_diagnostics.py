import asyncio
import time
import unittest

from proxy import SolarmanProxy
from diagnostics import MATRIX
from solarman import build_frame, parse_frame, modbus_crc

SERIAL = 3523724287


class FakeWriter:

    def __init__(self, port=12345):
        self.closing = False
        self.peer = ("192.168.10.168", port)

    def is_closing(self):
        return self.closing

    def get_extra_info(self, name):
        return self.peer


class FakeBridge:

    def __init__(self):
        self.calls = []
        self.mode = "valid"

    async def execute(
        self, frame, expected_writer=None, timeout=None
    ):
        self.calls.append(expected_writer)

        if self.mode == "timeout":
            raise asyncio.TimeoutError()

        if self.mode == "disconnect":
            raise ConnectionError("Disconnected")

        slave = frame["payload"][15]
        function = frame["payload"][16]

        if self.mode == "exception":
            rtu = bytes([slave, function | 0x80, 2])
        else:
            rtu = bytes([slave, function, 2, 0x12, 0x34])

        rtu += modbus_crc(rtu)

        return build_frame(
            0x1510, 0, SERIAL,
            bytes(14) + rtu
        )


class DiagnosticsTests(unittest.IsolatedAsyncioTestCase):

    def setUp(self):
        self.proxy = SolarmanProxy(
            "192.168.10.168", SERIAL,
            "localhost", 10000
        )

        self.writer = FakeWriter()
        self.proxy.sessions[self.writer.peer] = self.writer
        self.proxy.session_activity[self.writer] = time.monotonic()

        self.proxy.bridge = FakeBridge()

        self.diag = self.proxy.diagnostics
        self.diag.enabled = True
        self.diag.interval = 0
        self.diag.timeout = 0.1
        self.diag.max_requests = 10

    async def asyncTearDown(self):
        for writer in list(self.diag.tasks):
            await self.diag.remove_session(writer)

    def telemetry(self):
        return parse_frame(
            build_frame(0x4210, 0x1200, SERIAL, b"")
        )

    def ack(self):
        return parse_frame(
            build_frame(0x1210, 0x1200, SERIAL, b"")
        )

    def push(self):
        frame = self.telemetry()

        self.diag.logger_frame(self.writer, frame)
        self.diag.forwarded(self.writer, frame)
        self.diag.cloud_frame(self.writer, self.ack())

    async def test_fresh_session(self):
        self.assertIs(
            self.proxy.select_logger(), self.writer
        )

    async def test_stale_session(self):
        self.proxy.session_activity[self.writer] -= 60

        with self.assertRaises(ConnectionError):
            self.proxy.select_logger()

    async def test_closed_session(self):
        self.writer.closing = True

        with self.assertRaises(ConnectionError):
            self.proxy.select_logger()

    async def test_unvalidated_session(self):
        new = FakeWriter(12346)
        self.proxy.sessions[new.peer] = new

        with self.assertRaises(ConnectionError):
            self.proxy.select_logger()

    async def test_disabled_diagnostics(self):
        self.diag.enabled = False
        self.push()

        self.assertEqual(self.diag.tasks, {})
        self.assertEqual(
            self.diag.stats(self.writer).acknowledgements, 1
        )

    async def test_no_telemetry_no_diagnostics(self):
        self.diag.cloud_frame(self.writer, self.ack())
        self.assertEqual(self.diag.tasks, {})

    async def test_complete_matrix(self):
        self.push()

        await self.diag.tasks[self.writer]

        self.assertEqual(self.diag.cursor, len(MATRIX))
        self.assertEqual(
            len(self.proxy.bridge.calls), len(MATRIX)
        )
        self.assertEqual(
            self.diag.stats(self.writer).valid, len(MATRIX)
        )

    async def test_no_restart_after_completion(self):
        self.push()
        await self.diag.tasks[self.writer]

        self.push()

        self.assertEqual(
            len(self.proxy.bridge.calls), len(MATRIX)
        )

    async def test_timeout_progress(self):
        self.proxy.bridge.mode = "timeout"
        self.diag.max_requests = 1

        self.push()
        await self.diag.tasks[self.writer]

        self.assertEqual(self.diag.cursor, 1)
        self.assertEqual(
            self.diag.stats(self.writer).timeouts, 1
        )

    async def test_modbus_exception(self):
        self.proxy.bridge.mode = "exception"
        self.diag.max_requests = 1

        self.push()
        await self.diag.tasks[self.writer]

        self.assertEqual(self.diag.cursor, 1)
        self.assertEqual(
            self.diag.stats(self.writer).exceptions, 1
        )

    async def test_disconnect_preserves_cursor(self):
        self.proxy.bridge.mode = "disconnect"

        self.push()
        await self.diag.tasks[self.writer]

        self.assertEqual(self.diag.cursor, 0)

    async def test_resume_on_new_session(self):
        self.diag.max_requests = 1

        self.push()
        await self.diag.tasks[self.writer]

        self.assertEqual(self.diag.cursor, 1)

        await self.diag.remove_session(self.writer)

        self.proxy.sessions.clear()
        self.proxy.session_activity.clear()

        self.writer = FakeWriter(12346)

        self.proxy.sessions[self.writer.peer] = self.writer
        self.proxy.session_activity[self.writer] = time.monotonic()

        self.push()
        await self.diag.tasks[self.writer]

        self.assertEqual(self.diag.cursor, 2)

    async def test_unknown_response_counter(self):
        frame = parse_frame(
            build_frame(0x1510, 0, SERIAL, bytes(16))
        )

        self.diag.unknown_response(self.writer, 0, frame)

        self.assertEqual(
            self.diag.stats(self.writer).unknown_frames, 1
        )

    async def test_session_cleanup(self):
        self.push()
        await self.diag.remove_session(self.writer)

        self.assertNotIn(self.writer, self.diag.tasks)
        self.assertNotIn(self.writer, self.diag.sessions)


if __name__ == "__main__":
    unittest.main()
