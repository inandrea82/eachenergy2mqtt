import asyncio
import unittest
from unittest.mock import AsyncMock, call, patch

from native_client import NativeClient
from poller import NativePoller
from solarman import FrameParser, build_frame, parse_frame

from test_eachenergy import SERIAL
from test_electrical_queries import EXPECTED, native_response, sample_data
from test_inverter_status import (
    STATUS_PAYLOAD as PAYLOAD,
    STATUS_READING,
    STATUS_REQUEST,
    STATUS_RESPONSE,
    changed_response,
)


def response(sequence, serial=SERIAL, payload=PAYLOAD):
    return build_frame(
        0x1510,
        0x4000 | sequence,
        serial,
        payload,
    )


class NativeClientTests(unittest.IsolatedAsyncioTestCase):

    async def asyncSetUp(self):

        self.requests = []
        self.request_frames = []
        self.connections = 0
        self.writers = set()

        self.behavior = "normal"
        self.reply_payload = PAYLOAD
        self.reply_payloads = {}
        self.timeout_selectors = set()

        self.server = await asyncio.start_server(
            self.handle_client,
            "127.0.0.1",
            0,
        )

        port = self.server.sockets[0].getsockname()[1]

        self.client = NativeClient(
            "127.0.0.1",
            port,
            SERIAL,
            timeout=0.1,
            retries=1,
            retry_delay=0.01,
            reconnect_delay=0.01,
        )

    async def asyncTearDown(self):

        await self.client.close()

        for writer in list(self.writers):
            writer.close()

            await writer.wait_closed()

        self.server.close()
        await self.server.wait_closed()

    async def handle_client(self, reader, writer):

        self.connections += 1
        self.writers.add(writer)

        parser = FrameParser()

        try:
            while True:

                data = await reader.read(4096)

                if not data:
                    break

                for frame in parser.feed(data):

                    sequence = frame["sequence"] & 0xFF

                    self.requests.append(sequence)
                    self.request_frames.append(frame)
                    selector = frame["payload"][21]

                    if selector in self.timeout_selectors or self.behavior == "timeout" or (
                        self.behavior == "stale_first_connection"
                        and self.connections == 1
                    ):
                        continue

                    if self.behavior == "retry":

                        if len(self.requests) == 1:
                            continue

                    if self.behavior == "disconnect":

                        if len(self.requests) == 1:
                            return

                    if self.behavior == "unmatched":

                        writer.write(
                            response(sequence + 1)
                        )

                    if self.behavior == "wrong_serial":

                        writer.write(
                            response(sequence, SERIAL + 1)
                        )

                    if self.behavior == "unsolicited":

                        writer.write(
                            build_frame(
                                0x4710,
                                sequence,
                                SERIAL,
                                b"\x00",
                            )
                        )

                    if self.behavior == "short_unmatched":

                        writer.write(
                            response(
                                sequence + 1,
                                payload=bytes(14) + b"\x05\x00",
                            )
                        )

                    if self.behavior == "short_matched":

                        if len(self.requests) == 1:

                            writer.write(
                                response(
                                    sequence,
                                    payload=bytes(14) + b"\x05\x00",
                                )
                            )

                            await writer.drain()
                            continue

                    if self.behavior == "invalid":

                        invalid = bytearray(PAYLOAD)
                        invalid[-1] ^= 1

                        writer.write(
                            response(
                                sequence,
                                payload=bytes(invalid),
                            )
                        )

                    if self.behavior == "late":

                        if len(self.requests) == 1:
                            continue

                        writer.write(
                            response(sequence - 1)
                        )

                    if self.behavior == "wrong_selector_before_valid":
                        writer.write(response(sequence, payload=PAYLOAD))

                    raw = response(sequence, payload=self.reply_payloads.get(
                        selector, self.reply_payload
                    ))

                    if self.behavior == "invalid_outer_checksum":
                        raw = raw[:-2] + bytes([raw[-2] ^ 1]) + raw[-1:]

                    if self.behavior == "fragmented":

                        writer.write(raw[:20])
                        await writer.drain()

                        await asyncio.sleep(0.01)

                        writer.write(raw[20:])

                    else:
                        writer.write(raw)

                    await writer.drain()

        except (ConnectionError, OSError):
            pass

        finally:

            writer.close()

            try:
                await writer.wait_closed()
            except OSError:
                pass

            self.writers.discard(writer)

    async def test_success(self):

        result = await self.client.read_status()

        self.assertEqual(result, STATUS_READING)
        self.assertEqual(self.client.stats.valid, 1)
        self.assertEqual(len(self.request_frames), 1)
        frame = self.request_frames[0]
        self.assertEqual(frame["control"], 0x4510)
        self.assertEqual(frame["serial"], SERIAL)
        self.assertEqual(frame["sequence"], 1)
        self.assertEqual(frame["payload"], b"\x02" + bytes(14) + STATUS_REQUEST)

    async def test_failure_never_falls_back_to_eco_or_other_queries(self):
        self.behavior = "timeout"

        self.assertIsNone(await self.client.read_status())
        self.assertEqual(len(self.request_frames), 2)
        for frame in self.request_frames:
            self.assertEqual(frame["control"], 0x4510)
            self.assertEqual(
                frame["payload"], b"\x02" + bytes(14) + STATUS_REQUEST
            )

    async def test_invalid_status_identity_or_data_never_succeeds(self):
        from test_eachenergy import SOLARMAN_RESPONSE

        self.client.retries = 0
        for native in (
            changed_response(1, b"\x00\x02"),
            changed_response(5, b"\x03"),
            changed_response(6, b"\x01"),
            STATUS_REQUEST,  # Echo: valid frame, no status data.
            STATUS_RESPONSE[:-1],
            parse_frame(SOLARMAN_RESPONSE)["payload"][14:],
        ):
            with self.subTest(native=native.hex()):
                self.reply_payload = bytes(14) + native
                self.assertIsNone(await self.client.read_status())
                self.assertEqual(self.client.stats.valid, 0)

        self.assertEqual(self.client.stats.invalid, 6)
        self.reply_payload = PAYLOAD
        self.assertEqual(await self.client.read_status(), STATUS_READING)
        self.assertEqual(self.client.stats.valid, 1)

    async def test_invalid_outer_checksum_never_succeeds(self):
        self.behavior = "invalid_outer_checksum"
        self.client.retries = 0

        self.assertIsNone(await self.client.read_status())
        self.assertEqual(self.client.stats.valid, 0)

        self.behavior = "normal"
        self.assertEqual(await self.client.read_status(), STATUS_READING)

    async def test_poller_preserves_status_and_freshness_on_invalid_response(self):
        self.client.retries = 0
        poller = NativePoller(self.client, selectors=(0x02,))
        self.assertTrue(await poller.poll_once())
        previous_value = poller.last_value
        previous_success = poller.last_success
        previous_monotonic = poller.last_success_monotonic
        previous_age = poller.data_age

        self.reply_payload = bytes(14) + changed_response(6, b"\x03")
        self.assertFalse(await poller.poll_once())
        self.assertIs(poller.last_value, previous_value)
        self.assertEqual(poller.last_success, previous_success)
        self.assertEqual(poller.last_success_monotonic, previous_monotonic)
        self.assertGreater(poller.data_age, previous_age)

        self.reply_payload = bytes(14) + changed_response(7, b"\x00\x03")
        self.assertTrue(await poller.poll_once())
        self.assertEqual(poller.last_value["state"], "fault")
        self.assertEqual(poller.last_value["state_raw"], 3)
        self.assertGreater(poller.last_success_monotonic, previous_monotonic)
        self.assertEqual(poller.consecutive_failures, 0)
        self.assertEqual(poller.successful_cycles, 2)
        for frame in self.request_frames:
            self.assertEqual(frame["payload"][15:], STATUS_REQUEST)

    async def test_persistent_connection(self):

        await self.client.read_status()
        await self.client.read_status()

        self.assertEqual(self.connections, 1)
        self.assertEqual(self.requests, [1, 2])

    def electrical_replies(self):
        self.reply_payloads = {
            selector: bytes(14) + native_response(selector, sample_data(selector))
            for selector in EXPECTED
        }

    async def test_serialized_mixed_queries_use_expected_decoder(self):
        self.electrical_replies()
        results = await asyncio.gather(
            self.client.read_query(0x34),
            self.client.read_query(0x09),
            self.client.read_status(),
        )
        self.assertEqual(results, [EXPECTED[0x34], EXPECTED[0x09], STATUS_READING])
        self.assertEqual(self.requests, [1, 2, 3])
        self.assertEqual(self.connections, 1)
        self.assertEqual([frame["payload"][21] for frame in self.request_frames],
                         [0x34, 0x09, 0x02])
        self.assertIsNone(self.client.pending_selector)

    async def test_same_sequence_wrong_query_is_ignored_before_valid_reply(self):
        self.electrical_replies()
        self.behavior = "wrong_selector_before_valid"
        self.assertEqual(await self.client.read_query(0x34), EXPECTED[0x34])
        self.assertEqual(self.client.stats.invalid, 1)
        self.assertEqual(self.client.stats.valid, 1)
        self.assertEqual(len(self.requests), 1)

    async def test_unsupported_selectors_never_open_socket(self):
        for selector in (4, 0x36, 0x0B, 0xB4, 0xB7, 0xB5, 0xEB, None, True):
            with self.subTest(selector=selector):
                with self.assertRaises(ValueError):
                    await self.client.read_query(selector)
                with self.assertRaises(ValueError):
                    await self.client.request_query(selector)
        self.assertEqual(self.client.stats.connections, 0)
        self.assertEqual(self.client.stats.requests, 0)
        self.assertEqual(self.request_frames, [])
        self.assertIsNone(self.client.pending_selector)

    async def test_all_groups_poll_over_one_connection_and_preserve_failed_group(self):
        self.electrical_replies()
        self.client.retries = 0
        poller = NativePoller(self.client)
        self.assertTrue(await poller.poll_once())
        self.assertEqual([frame["payload"][21] for frame in self.request_frames],
                         [2, 0x34, 0x06, 9, 8])
        self.assertEqual(self.connections, 1)
        self.assertEqual(self.client.stats.valid, 5)
        previous = poller.groups[0x34]
        previous_value = previous.value
        previous_success = previous.last_success
        previous_monotonic = previous.last_success_monotonic

        self.timeout_selectors.add(0x34)
        self.assertFalse(await poller.poll_once())
        self.assertEqual(self.client.stats.valid, 9)
        self.assertIs(previous.value, previous_value)
        self.assertEqual(previous.last_success, previous_success)
        self.assertEqual(previous.last_success_monotonic, previous_monotonic)
        self.assertEqual(poller.groups[9].successful_reads, 2)
        self.assertEqual(poller.partial_cycles, 1)
        self.assertEqual(poller.last_success_monotonic, previous_monotonic)

        self.timeout_selectors.clear()
        self.assertTrue(await poller.poll_once())
        self.assertEqual(previous.consecutive_failures, 0)
        self.assertGreater(previous.last_success_monotonic, previous_monotonic)
        self.assertEqual(self.connections, 1)

    async def test_timeout(self):

        self.behavior = "timeout"

        result = await self.client.read_status()

        self.assertIsNone(result)
        self.assertEqual(self.client.stats.timeouts, 2)
        self.assertEqual(self.client.stats.retries, 1)

    async def test_retry(self):

        self.behavior = "retry"

        result = await self.client.read_status()

        self.assertEqual(result, STATUS_READING)
        self.assertEqual(self.requests, [1, 2])
        self.assertEqual(self.client.stats.timeouts, 1)

    async def test_reconnect(self):

        self.behavior = "disconnect"

        result = await self.client.read_status()

        self.assertEqual(result, STATUS_READING)
        self.assertEqual(self.connections, 2)

    async def test_unmatched(self):

        self.behavior = "unmatched"

        result = await self.client.read_status()

        self.assertEqual(result, STATUS_READING)
        self.assertEqual(self.client.stats.unmatched, 1)

    async def test_wrong_serial(self):

        self.behavior = "wrong_serial"

        result = await self.client.read_status()

        self.assertEqual(result, STATUS_READING)
        self.assertEqual(self.client.stats.unmatched, 1)

    async def test_unsolicited(self):

        self.behavior = "unsolicited"

        result = await self.client.read_status()

        self.assertEqual(result, STATUS_READING)
        self.assertEqual(self.client.stats.unsolicited, 1)

    async def test_short_unmatched(self):

        self.behavior = "short_unmatched"

        result = await self.client.read_status()

        self.assertEqual(result, STATUS_READING)
        self.assertEqual(self.client.stats.short_responses, 1)
        self.assertEqual(self.client.stats.unmatched, 1)

    async def test_short_matched_retry(self):

        self.behavior = "short_matched"

        result = await self.client.read_status()

        self.assertEqual(result, STATUS_READING)
        self.assertEqual(self.client.stats.retries, 1)
        self.assertEqual(self.client.stats.short_responses, 1)

    async def test_invalid_crc(self):

        self.behavior = "invalid"

        result = await self.client.read_status()

        self.assertEqual(result, STATUS_READING)
        self.assertEqual(self.client.stats.invalid, 1)

    async def test_fragmented_frame(self):

        self.behavior = "fragmented"

        result = await self.client.read_status()

        self.assertEqual(result, STATUS_READING)

    async def test_late_response(self):

        self.behavior = "late"

        result = await self.client.read_status()

        self.assertEqual(result, STATUS_READING)
        self.assertEqual(self.client.stats.unmatched, 1)

    async def test_sequence_rollover(self):

        await self.client.connect()

        self.client.sequence = 254

        await self.client.read_status()
        await self.client.read_status()

        self.assertEqual(self.requests, [255, 1])
        self.assertEqual(self.connections, 2)

    async def test_serialized_requests(self):

        results = await asyncio.gather(
            self.client.read_status(),
            self.client.read_status(),
        )

        self.assertEqual(results[0], STATUS_READING)
        self.assertEqual(results[1], STATUS_READING)
        self.assertEqual(self.requests, [1, 2])
        self.assertEqual(self.connections, 1)

    async def test_close(self):

        await self.client.read_status()
        await self.client.close()

        self.assertFalse(self.client.connected)
        self.assertIsNone(self.client.pending)
        self.assertIsNone(self.client.reader_task)

    async def test_stale_socket_closed_after_three_timeouts_across_cycles(self):
        self.behavior = "timeout"
        self.client.retries = 0
        await self.client.connect()
        writer = self.client.writer
        reader_task = self.client.reader_task

        for streak in (1, 2):
            self.assertIsNone(await self.client.read_status())
            self.assertTrue(self.client.connected)
            self.assertEqual(self.client.consecutive_timeouts, streak)

        self.assertIsNone(await self.client.read_status())
        self.assertFalse(self.client.connected)
        self.assertTrue(writer.is_closing())
        self.assertTrue(reader_task.done())
        self.assertIsNone(self.client.reader_task)
        self.assertIsNone(self.client.pending)
        self.assertEqual(self.connections, 1)
        self.assertEqual(self.requests, [1, 2, 3])
        self.assertEqual(self.client.stats.stale_closures, 1)
        self.assertEqual(self.client.stats.response_timeouts, 3)
        self.assertEqual(self.client.stats.timeouts, 3)

    async def test_reconnect_after_stale_socket_in_same_cycle(self):
        self.behavior = "stale_first_connection"
        self.client.retries = 3
        self.client.reconnect_delay = 5

        with patch("native_client.asyncio.sleep", new=AsyncMock()) as sleep:
            result = await self.client.read_status()

        self.assertEqual(sleep.await_args_list, [
            call(self.client.retry_delay),
            call(self.client.retry_delay),
            call(self.client.reconnect_delay),
        ])
        self.assertEqual(result, STATUS_READING)
        self.assertEqual(self.connections, 2)
        self.assertEqual(self.requests, [1, 2, 3, 1])
        self.assertEqual(self.client.consecutive_timeouts, 0)
        self.assertEqual(self.client.stats.stale_closures, 1)
        self.assertEqual(self.client.stats.retries, 3)
        self.assertTrue(self.client.connected)

    async def test_reconnect_after_exhausted_stale_cycle(self):
        self.behavior = "timeout"
        self.client.retries = 2
        self.assertIsNone(await self.client.read_status())
        self.assertFalse(self.client.connected)

        self.behavior = "normal"
        self.assertEqual(await self.client.read_status(), STATUS_READING)
        self.assertEqual(self.connections, 2)
        self.assertEqual(self.requests, [1, 2, 3, 1])
        self.assertEqual(self.client.consecutive_timeouts, 0)

    async def test_valid_read_resets_timeout_streak(self):
        self.client.retries = 0
        self.behavior = "timeout"
        for _ in range(2):
            self.assertIsNone(await self.client.read_status())

        self.behavior = "normal"
        self.assertEqual(await self.client.read_status(), STATUS_READING)
        self.assertEqual(self.client.consecutive_timeouts, 0)

        self.behavior = "timeout"
        for _ in range(2):
            self.assertIsNone(await self.client.read_status())
            self.assertTrue(self.client.connected)

        self.assertEqual(self.connections, 1)
        self.assertEqual(self.requests, [1, 2, 3, 4, 5])
        self.assertIsNone(await self.client.read_status())
        self.assertFalse(self.client.connected)
        self.assertEqual(self.client.stats.stale_closures, 1)

    async def test_new_socket_resets_timeout_streak(self):
        self.client.retries = 1
        self.behavior = "timeout"
        self.assertIsNone(await self.client.read_status())
        await self.client.close()

        self.client.retries = 0
        self.assertIsNone(await self.client.read_status())
        self.assertTrue(self.client.connected)
        self.assertEqual(self.client.consecutive_timeouts, 1)
        self.assertEqual(self.client.stats.stale_closures, 0)
        self.assertEqual(self.connections, 2)

    async def test_connect_timeout_accounting_and_retry_delay(self):
        self.client.reconnect_delay = 5
        with (
            patch("native_client.asyncio.open_connection",
                  new=AsyncMock(side_effect=TimeoutError)),
            patch("native_client.asyncio.sleep", new=AsyncMock()) as sleep,
        ):
            self.assertIsNone(await self.client.read_status())

        sleep.assert_awaited_once_with(self.client.reconnect_delay)
        self.assertEqual(self.client.stats.timeouts, 2)
        self.assertEqual(self.client.stats.connect_timeouts, 2)
        self.assertEqual(self.client.stats.write_timeouts, 0)
        self.assertEqual(self.client.stats.response_timeouts, 0)
        self.assertEqual(self.client.stats.requests, 0)
        self.assertEqual(self.client.stats.connections, 0)
        self.assertEqual(self.client.consecutive_timeouts, 0)
        self.assertEqual(self.client.stats.stale_closures, 0)
        self.assertFalse(self.client.connected)
        self.assertIsNone(self.client.reader_task)

    async def test_write_timeout_accounting(self):
        self.client.retries = 0
        self.behavior = "timeout"
        await self.client.connect()
        with patch.object(self.client.writer, "drain",
                          new=AsyncMock(side_effect=TimeoutError)):
            self.assertIsNone(await self.client.read_status())

        self.assertEqual(self.client.stats.timeouts, 1)
        self.assertEqual(self.client.stats.connect_timeouts, 0)
        self.assertEqual(self.client.stats.write_timeouts, 1)
        self.assertEqual(self.client.stats.response_timeouts, 0)
        self.assertEqual(self.client.consecutive_timeouts, 1)
        self.assertIsNone(self.client.pending)

    async def test_response_timeout_classified_when_transport_closes(self):
        self.client.retries = 0
        self.behavior = "timeout"
        await self.client.connect()
        writer = self.client.writer
        original_request = self.client.request_status

        async def close_after_timeout():
            try:
                return await original_request()
            finally:
                writer.close()

        with patch.object(self.client, "request_status", close_after_timeout):
            self.assertIsNone(await self.client.read_status())

        self.assertEqual(self.client.stats.connect_timeouts, 0)
        self.assertEqual(self.client.stats.response_timeouts, 1)
        self.assertEqual(self.client.stats.timeouts, 1)
        self.assertFalse(self.client.connected)
        self.assertIsNone(self.client.reader_task)

    async def test_cancellation_during_request_cleans_up_socket(self):
        self.behavior = "timeout"
        await self.client.connect()
        writer = self.client.writer
        reader_task = self.client.reader_task
        draining = asyncio.Event()

        async def blocked_drain():
            draining.set()
            await asyncio.Event().wait()

        with patch.object(writer, "drain", blocked_drain):
            task = asyncio.create_task(self.client.read_status())
            await asyncio.wait_for(draining.wait(), 1)
            _, future = self.client.pending
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

        self.assertTrue(future.cancelled())
        self.assertTrue(writer.is_closing())
        self.assertTrue(reader_task.done())
        self.assertIsNone(self.client.pending)
        self.assertIsNone(self.client.reader_task)
        self.assertFalse(self.client.connected)
        self.assertEqual(self.client.stats.timeouts, 0)
        self.assertEqual(self.client.stats.errors, 0)

    async def test_cancellation_during_retry_delay_cleans_up_socket(self):
        self.behavior = "timeout"
        await self.client.connect()
        writer = self.client.writer
        reader_task = self.client.reader_task
        sleeping = asyncio.Event()

        async def blocked_sleep(delay):
            sleeping.set()
            await asyncio.Event().wait()

        with patch("native_client.asyncio.sleep", blocked_sleep):
            task = asyncio.create_task(self.client.read_status())
            await asyncio.wait_for(sleeping.wait(), 1)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

        self.assertTrue(writer.is_closing())
        self.assertTrue(reader_task.done())
        self.assertIsNone(self.client.pending)
        self.assertIsNone(self.client.reader_task)
        self.assertEqual(self.client.stats.timeouts, 1)
        self.assertEqual(self.client.stats.errors, 0)

    async def test_cancellation_during_connect(self):
        connecting = asyncio.Event()

        async def blocked_connect(host, port):
            connecting.set()
            await asyncio.Event().wait()

        with patch("native_client.asyncio.open_connection", blocked_connect):
            task = asyncio.create_task(self.client.read_status())
            await asyncio.wait_for(connecting.wait(), 1)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task

        self.assertIsNone(self.client.pending)
        self.assertIsNone(self.client.reader_task)
        self.assertIsNone(self.client.writer)
        self.assertEqual(self.client.stats.timeouts, 0)
        self.assertEqual(self.client.stats.errors, 0)
