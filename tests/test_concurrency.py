import asyncio
import unittest

from proxy import SolarmanProxy
from bridge import ModbusBridge
from solarman import (
    build_frame,
    parse_frame,
    build_modbus_read
)


class FakeWriter:

    def __init__(self):
        self.data = []
        self.draining = False
        self.overlap = False

    def write(self, data):

        if self.draining:
            self.overlap = True

        self.data.append(bytes(data))

    async def drain(self):

        self.draining = True

        try:
            await asyncio.sleep(0.01)
        finally:
            self.draining = False

    def is_closing(self):
        return False


class ConcurrencyTests(unittest.IsolatedAsyncioTestCase):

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
        self.bridge.timeout = 0.1

    def frame(self, control=0x1210, sequence=0):

        return parse_frame(
            build_frame(
                control,
                sequence,
                self.serial,
                bytes(10)
            )
        )

    async def test_concurrent_cloud_writes(self):

        frames = [
            self.frame(sequence=i)
            for i in range(10)
        ]

        await asyncio.gather(*[
            self.proxy.send_cloud_frame(
                frame, self.writer
            )
            for frame in frames
        ])

        self.assertFalse(self.writer.overlap)
        self.assertEqual(len(self.writer.data), 10)

        for raw in self.writer.data:
            parse_frame(raw)

    async def test_local_and_cloud_writes(self):

        local = parse_frame(
            build_modbus_read(
                self.serial, 100, 1, 3, 0, 1
            )
        )

        results = await asyncio.gather(
            self.proxy.send_cloud_frame(
                self.frame(), self.writer
            ),
            self.bridge.execute(local),
            return_exceptions=True
        )

        self.assertIsNone(results[0])

        self.assertIsInstance(
            results[1], asyncio.TimeoutError
        )

        self.assertFalse(self.writer.overlap)
        self.assertEqual(len(self.writer.data), 2)
        self.assertIsNone(self.bridge.pending)

        for raw in self.writer.data:
            parse_frame(raw)

    async def test_fragmented_frame_not_forwarded_early(self):

        reader = asyncio.StreamReader()
        raw = self.frame()["raw"]

        task = asyncio.create_task(
            self.proxy.relay(
                reader,
                self.writer,
                "CLOUD -> LOGGER",
                self.writer
            )
        )

        reader.feed_data(raw[:5])

        await asyncio.sleep(0.01)

        self.assertEqual(self.writer.data, [])

        reader.feed_data(raw[5:])
        reader.feed_eof()

        await asyncio.wait_for(task, timeout=1)

        self.assertEqual(self.writer.data, [raw])


if __name__ == "__main__":
    unittest.main()
