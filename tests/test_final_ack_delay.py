import asyncio
import unittest

from unittest.mock import AsyncMock, Mock

from proxy import SolarmanProxy
from solarman import build_frame, parse_frame


SERIAL = 3523724287


def make_ack(sequence=0x130D):
    return parse_frame(
        build_frame(
            0x1710,
            sequence,
            SERIAL,
            bytes.fromhex("00 01 1b 52 19 6b 3c 00 00 00")
        )
    )


class FinalAckDelayTests(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self):
        self.proxy = SolarmanProxy.__new__(SolarmanProxy)

        self.proxy.serial = SERIAL
        self.proxy.final_ack_delay_enabled = True
        self.proxy.final_ack_delay_seconds = 0.02
        self.proxy.final_ack_tasks = {}
        self.proxy.send_cloud_frame = AsyncMock()
        self.proxy.diagnostics = Mock()

        self.writer = Mock()
        self.writer.is_closing.return_value = False
        self.writer.get_extra_info.return_value = (
            "192.168.10.168", 56039
        )

    async def asyncTearDown(self):
        tasks = [
            task
            for pending in self.proxy.final_ack_tasks.values()
            for task in pending.values()
        ]

        for task in tasks:
            task.cancel()

        if tasks:
            await asyncio.gather(
                *tasks,
                return_exceptions=True
            )

    async def test_ack_is_not_forwarded_immediately(self):
        frame = make_ack()

        self.proxy.defer_final_ack(frame, self.writer)

        self.proxy.send_cloud_frame.assert_not_awaited()

    async def test_ack_is_forwarded_after_delay(self):
        frame = make_ack()

        self.proxy.defer_final_ack(frame, self.writer)

        task = self.proxy.final_ack_tasks[
            self.writer
        ][frame["sequence"]]

        await task

        self.proxy.send_cloud_frame.assert_awaited_once_with(
            frame, self.writer
        )

    async def test_duplicate_does_not_restart_timer(self):
        frame = make_ack()

        self.proxy.defer_final_ack(frame, self.writer)

        first = self.proxy.final_ack_tasks[
            self.writer
        ][frame["sequence"]]

        self.proxy.defer_final_ack(frame, self.writer)

        second = self.proxy.final_ack_tasks[
            self.writer
        ][frame["sequence"]]

        self.assertIs(first, second)

        await first

        self.proxy.send_cloud_frame.assert_awaited_once()

    async def test_cancelled_ack_is_not_forwarded(self):
        frame = make_ack()

        self.proxy.defer_final_ack(frame, self.writer)

        task = self.proxy.final_ack_tasks[
            self.writer
        ][frame["sequence"]]

        await asyncio.sleep(0)

        task.cancel()

        await asyncio.gather(
            task,
            return_exceptions=True
        )

        self.proxy.send_cloud_frame.assert_not_awaited()

        self.assertEqual(
            self.proxy.final_ack_tasks[self.writer],
            {}
        )

    async def test_closed_writer_is_not_used(self):
        frame = make_ack()

        self.writer.is_closing.return_value = True

        self.proxy.defer_final_ack(frame, self.writer)

        task = self.proxy.final_ack_tasks[
            self.writer
        ][frame["sequence"]]

        await task

        self.proxy.send_cloud_frame.assert_not_awaited()

    async def test_sessions_are_isolated(self):
        frame = make_ack()

        other = Mock()
        other.is_closing.return_value = False
        other.get_extra_info.return_value = (
            "192.168.10.168", 54936
        )

        self.proxy.defer_final_ack(frame, self.writer)
        self.proxy.defer_final_ack(frame, other)

        first = self.proxy.final_ack_tasks[
            self.writer
        ][frame["sequence"]]

        second = self.proxy.final_ack_tasks[
            other
        ][frame["sequence"]]

        self.assertIsNot(first, second)

        await asyncio.gather(first, second)

        self.assertEqual(
            self.proxy.send_cloud_frame.await_count,
            2
        )

    async def test_original_frame_is_preserved(self):
        frame = make_ack()
        original = frame["raw"]

        self.proxy.defer_final_ack(frame, self.writer)

        task = self.proxy.final_ack_tasks[
            self.writer
        ][frame["sequence"]]

        await task

        forwarded = (
            self.proxy.send_cloud_frame.await_args.args[0]
        )

        self.assertEqual(forwarded["raw"], original)

    async def test_diagnostics_called_after_release(self):
        frame = make_ack()

        self.proxy.defer_final_ack(frame, self.writer)

        self.proxy.diagnostics.cloud_frame.assert_not_called()

        task = self.proxy.final_ack_tasks[
            self.writer
        ][frame["sequence"]]

        await task

        self.proxy.diagnostics.cloud_frame.assert_called_once_with(
            self.writer, frame
        )

    async def test_write_failure_closes_session(self):
        frame = make_ack()

        self.proxy.send_cloud_frame.side_effect = (
            ConnectionError("Connection lost")
        )

        self.proxy.defer_final_ack(frame, self.writer)

        task = self.proxy.final_ack_tasks[
            self.writer
        ][frame["sequence"]]

        await task

        self.writer.close.assert_called_once()

        self.assertEqual(
            self.proxy.final_ack_tasks[self.writer],
            {}
        )


if __name__ == "__main__":
    unittest.main()
