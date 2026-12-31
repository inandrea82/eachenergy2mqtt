"""Loopback integration tests. No real device or MQTT broker is involved."""

import asyncio
import unittest

from native_bridge import NativeBridge
from native_client import NativeClient
from solarman import build_frame, build_modbus_read, modbus_crc, parse_frame
from test_inverter_status import STATUS_PAYLOAD, STATUS_READING

SERIAL = 123456


async def receive(reader):
    async with asyncio.timeout(2):
        header = await reader.readexactly(3)
        size = int.from_bytes(header[1:], "little")
        return parse_frame(header + await reader.readexactly(size + 10))


def request(function=3, serial=SERIAL):
    return build_modbus_read(serial, 0x9A52, 1, function, 0, 1)


def reply(seq, rtu):
    return build_frame(0x1510, 0x4100 | seq, SERIAL,
                       b"\x02" + bytes(13) + rtu + modbus_crc(rtu))


class BridgeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.devices = asyncio.Queue()
        self.writers = []

        def accept(reader, writer):
            self.writers.append(writer)
            self.devices.put_nowait((reader, writer))

        device = await asyncio.start_server(accept, "127.0.0.1", 0)
        self.client = NativeClient(*device.sockets[0].getsockname(), SERIAL, timeout=1)
        self.bridge = NativeBridge(self.client)
        self.device = device
        self.context = self.bridge.listen("127.0.0.1", 0)
        listener = await self.context.__aenter__()
        self.address = listener.sockets[0].getsockname()

    async def connect(self):
        reader, writer = await asyncio.open_connection(*self.address)
        self.writers.append(writer)
        return reader, writer

    async def asyncTearDown(self):
        self.device.close()
        if not self.bridge.closing:
            await asyncio.wait_for(self.context.__aexit__(None, None, None), 2)
        await self.client.close()
        for writer in self.writers:
            writer.close()
            await writer.wait_closed()
        await asyncio.wait_for(self.device.wait_closed(), 2)

    async def test_shutdown_closes_idle_connections(self):
        reader, _ = await self.connect()
        async with asyncio.timeout(2):
            while not self.bridge.connections:
                await asyncio.sleep(0)
            await self.context.__aexit__(None, None, None)
            self.assertEqual(await reader.read(), b"")
        self.assertFalse(self.bridge.connections)

    async def test_poll_and_fragmented_bridge_reads_share_socket_and_sequence(self):
        reader, writer = await self.connect()
        polling = asyncio.create_task(self.client.read_status())
        device, answer = await asyncio.wait_for(self.devices.get(), 2)
        self.assertEqual((await receive(device))["sequence"], 1)
        packet = request()
        writer.write(packet[:5])
        await writer.drain()
        writer.write(packet[5:])
        async with asyncio.timeout(1):
            while not self.bridge.busy:
                await asyncio.sleep(0)
        self.assertEqual(self.client.stats.requests, 1)
        # Another local request is refused while the first is queued.
        other, extra = await self.connect()
        extra.write(packet)
        self.assertEqual(await asyncio.wait_for(other.read(), 1), b"")
        answer.write(build_frame(0x1510, 1, SERIAL, STATUS_PAYLOAD))
        self.assertEqual(await polling, STATUS_READING)
        for seq, fc, rtu in ((2, 3, b"\x01\x03\x02\x00*"),
                             (3, 4, b"\x01\x04\x02\x00*"),
                             (4, 4, b"\x01\x84\x02")):
            if seq > 2:
                writer.write(request(fc))
            self.assertEqual((await receive(device))["raw"],
                             build_modbus_read(SERIAL, seq, 1, fc, 0, 1))
            answer.write(reply(seq, rtu))
            self.assertEqual((await receive(reader))["raw"], reply(0x52, rtu))
        self.assertEqual(self.client.stats.connections, 1)
        self.assertEqual(self.client.stats.valid, 4)

    async def test_invalid_requests_never_connect_to_logger(self):
        # Unsupported function with correct checksums, and damaged frames.
        payload = parse_frame(request())["payload"]
        rtu = b"\x01\x06" + payload[17:-2]
        unsupported = build_frame(0x4510, 1, SERIAL, payload[:15] + rtu + modbus_crc(rtu))
        bad_crc = build_frame(0x4510, 1, SERIAL, payload[:-1] + bytes([payload[-1] ^ 1]))
        for data in (unsupported, bad_crc, request(serial=1), request()[:-1] + b"\x00",
                     b"\xa5\xff\xff", request()[:10]):
            reader, writer = await self.connect()
            writer.write(data)
            writer.write_eof()
            self.assertEqual(await asyncio.wait_for(reader.read(), 2), b"")
        self.assertEqual(self.client.stats.connections, 0)
        self.assertTrue(self.devices.empty())

    async def test_timeout_and_late_reply_do_not_corrupt_next_poll(self):
        self.client.timeout = 0.1
        reader, writer = await self.connect()
        writer.write(request())
        device, answer = await asyncio.wait_for(self.devices.get(), 2)
        self.assertEqual((await receive(device))["sequence"], 1)
        answer.write(reply(1, b"\x01\x04\x02\x00*"))  # mismatched function
        self.assertEqual(await asyncio.wait_for(reader.read(), 2), b"")
        self.assertEqual(self.client.stats.retries, 0)
        self.assertEqual(self.client.stats.invalid, 1)
        self.assertEqual(self.client.stats.response_timeouts, 1)
        polling = asyncio.create_task(self.client.read_status())
        self.assertEqual((await receive(device))["sequence"], 2)
        answer.write(reply(1, b"\x01\x03\x02\x00*"))
        answer.write(build_frame(0x1510, 2, SERIAL, STATUS_PAYLOAD))
        self.assertEqual(await polling, STATUS_READING)
        self.assertEqual(self.client.stats.unmatched, 1)
        self.assertIsNone(self.client.pending_modbus)
