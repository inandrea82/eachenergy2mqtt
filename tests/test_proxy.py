import asyncio
import unittest

from proxy import SolarmanProxy
from bridge import ModbusBridge
from solarman import build_frame, parse_frame


class FakeWriter:

    def __init__(self):
        self.data = []

    def write(self, data):
        self.data.append(bytes(data))

    async def drain(self):
        await asyncio.sleep(0)

    def is_closing(self):
        return False


class ProxyTests(unittest.IsolatedAsyncioTestCase):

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

        self.logger = FakeWriter()
        self.cloud = FakeWriter()

        self.request = {
            "slave": 1,
            "function": 3,
            "address": 0,
            "count": 1
        }

    def frame(self, control, sequence=187):

        return parse_frame(
            build_frame(
                control,
                sequence,
                self.serial,
                bytes(23)
            )
        )

    async def relay(self, chunks, direction):

        reader = asyncio.StreamReader()

        for chunk in chunks:
            reader.feed_data(chunk)

        reader.feed_eof()

        writer = (
            self.cloud
            if direction == "LOGGER -> CLOUD"
            else self.logger
        )

        await self.proxy.relay(
            reader,
            writer,
            direction,
            self.logger
        )

    async def test_cloud_ack_unchanged(self):

        frame = self.frame(0x1210)

        await self.relay(
            [frame["raw"]],
            "CLOUD -> LOGGER"
        )

        self.assertEqual(
            self.logger.data,
            [frame["raw"]]
        )

    async def test_fragmented_cloud_frame(self):

        frame = self.frame(0x1210)
        raw = frame["raw"]

        await self.relay(
            [raw[:5], raw[5:12], raw[12:]],
            "CLOUD -> LOGGER"
        )

        self.assertEqual(
            self.logger.data,
            [raw]
        )

    async def test_multiple_cloud_frames(self):

        first = self.frame(0x1210, 1)
        second = self.frame(0x1710, 2)

        await self.relay(
            [first["raw"] + second["raw"]],
            "CLOUD -> LOGGER"
        )

        self.assertEqual(
            self.logger.data,
            [first["raw"], second["raw"]]
        )

    async def test_local_response_not_forwarded(self):

        self.bridge.transactions.reserve(
            self.logger, 187, self.request
        )

        self.bridge.transactions.expire(
            self.logger, 187
        )

        frame = self.frame(0x1510)

        await self.relay(
            [frame["raw"]],
            "LOGGER -> CLOUD"
        )

        self.assertEqual(self.cloud.data, [])

    async def test_telemetry_forwarded(self):

        self.bridge.transactions.reserve(
            self.logger, 187, self.request
        )

        frame = self.frame(0x4210)

        await self.relay(
            [frame["raw"]],
            "LOGGER -> CLOUD"
        )

        self.assertEqual(
            self.cloud.data,
            [frame["raw"]]
        )

    async def test_cloud_collision_roundtrip(self):

        self.bridge.transactions.reserve(
            self.logger, 187, self.request
        )

        request = self.frame(0x4510)

        await self.relay(
            [request["raw"]],
            "CLOUD -> LOGGER"
        )

        mapped = parse_frame(
            self.logger.data[0]
        )

        sequence = mapped["sequence"] & 0xFF

        self.assertNotEqual(sequence, 187)

        response = self.frame(
            0x1510, 0x0600 | sequence
        )

        await self.relay(
            [response["raw"]],
            "LOGGER -> CLOUD"
        )

        restored = parse_frame(
            self.cloud.data[0]
        )

        self.assertEqual(
            restored["sequence"],
            0x06BB
        )

    async def test_passive_observer_is_called_after_unchanged_cloud_forwarding(self):
        frame = self.frame(0x4210)
        seen = []
        def observe(received):
            self.assertEqual(self.cloud.data, [frame["raw"]])
            seen.append(received)
        self.proxy.telemetry_observer = observe
        await self.relay([frame["raw"]], "LOGGER -> CLOUD")
        self.assertEqual(seen, [frame])

    async def test_passive_observer_failure_never_changes_telemetry_or_ack(self):
        def failing_observer(frame):
            raise RuntimeError("observer failed")
        self.proxy.telemetry_observer = failing_observer
        frames = [self.frame(0x4210, sequence) for sequence in (1, 2)]
        with self.assertLogs("proxy", level="WARNING"):
            await self.relay([f["raw"] for f in frames], "LOGGER -> CLOUD")
        self.assertEqual(self.cloud.data, [f["raw"] for f in frames])
        ack = self.frame(0x1210)
        await self.relay([ack["raw"]], "CLOUD -> LOGGER")
        self.assertEqual(self.logger.data, [ack["raw"]])

    async def test_cloud_sequence_excluded(self):

        await self.proxy.send_cloud_frame(
            self.frame(0x4510, 0),
            self.logger
        )

        excluded = (
            self.proxy.cloud_transactions.reserved_sequences(
                self.logger
            )
        )

        transaction = self.bridge.transactions.allocate(
            self.logger,
            self.request,
            excluded
        )

        self.assertNotEqual(
            transaction.sequence, 0
        )


if __name__ == "__main__":
    unittest.main()
