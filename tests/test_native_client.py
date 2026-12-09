import asyncio
import unittest

from native_client import NativeClient
from solarman import FrameParser, build_frame, parse_frame

from test_eachenergy import (
    SERIAL,
    SOLARMAN_RESPONSE,
)

PAYLOAD = parse_frame(SOLARMAN_RESPONSE)["payload"]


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
        self.connections = 0
        self.writers = set()

        self.behavior = "normal"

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

                    if self.behavior == "timeout":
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

                    raw = response(sequence)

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

        result = await self.client.read_eco()

        self.assertEqual(len(result), 10)
        self.assertEqual(self.client.stats.valid, 1)

    async def test_persistent_connection(self):

        await self.client.read_eco()
        await self.client.read_eco()

        self.assertEqual(self.connections, 1)
        self.assertEqual(self.requests, [1, 2])

    async def test_timeout(self):

        self.behavior = "timeout"

        result = await self.client.read_eco()

        self.assertIsNone(result)
        self.assertEqual(self.client.stats.timeouts, 2)
        self.assertEqual(self.client.stats.retries, 1)

    async def test_retry(self):

        self.behavior = "retry"

        result = await self.client.read_eco()

        self.assertEqual(len(result), 10)
        self.assertEqual(self.requests, [1, 2])
        self.assertEqual(self.client.stats.timeouts, 1)

    async def test_reconnect(self):

        self.behavior = "disconnect"

        result = await self.client.read_eco()

        self.assertEqual(len(result), 10)
        self.assertEqual(self.connections, 2)

    async def test_unmatched(self):

        self.behavior = "unmatched"

        result = await self.client.read_eco()

        self.assertEqual(len(result), 10)
        self.assertEqual(self.client.stats.unmatched, 1)

    async def test_wrong_serial(self):

        self.behavior = "wrong_serial"

        result = await self.client.read_eco()

        self.assertEqual(len(result), 10)
        self.assertEqual(self.client.stats.unmatched, 1)

    async def test_unsolicited(self):

        self.behavior = "unsolicited"

        result = await self.client.read_eco()

        self.assertEqual(len(result), 10)
        self.assertEqual(self.client.stats.unsolicited, 1)

    async def test_short_unmatched(self):

        self.behavior = "short_unmatched"

        result = await self.client.read_eco()

        self.assertEqual(len(result), 10)
        self.assertEqual(self.client.stats.short_responses, 1)
        self.assertEqual(self.client.stats.unmatched, 1)

    async def test_short_matched_retry(self):

        self.behavior = "short_matched"

        result = await self.client.read_eco()

        self.assertEqual(len(result), 10)
        self.assertEqual(self.client.stats.retries, 1)
        self.assertEqual(self.client.stats.short_responses, 1)

    async def test_invalid_crc(self):

        self.behavior = "invalid"

        result = await self.client.read_eco()

        self.assertEqual(len(result), 10)
        self.assertEqual(self.client.stats.invalid, 1)

    async def test_fragmented_frame(self):

        self.behavior = "fragmented"

        result = await self.client.read_eco()

        self.assertEqual(len(result), 10)

    async def test_late_response(self):

        self.behavior = "late"

        result = await self.client.read_eco()

        self.assertEqual(len(result), 10)
        self.assertEqual(self.client.stats.unmatched, 1)

    async def test_sequence_rollover(self):

        await self.client.connect()

        self.client.sequence = 254

        await self.client.read_eco()
        await self.client.read_eco()

        self.assertEqual(self.requests, [255, 1])
        self.assertEqual(self.connections, 2)

    async def test_serialized_requests(self):

        results = await asyncio.gather(
            self.client.read_eco(),
            self.client.read_eco(),
        )

        self.assertEqual(len(results[0]), 10)
        self.assertEqual(len(results[1]), 10)
        self.assertEqual(self.requests, [1, 2])
        self.assertEqual(self.connections, 1)

    async def test_close(self):

        await self.client.read_eco()
        await self.client.close()

        self.assertFalse(self.client.connected)
        self.assertIsNone(self.client.pending)
        self.assertIsNone(self.client.reader_task)
