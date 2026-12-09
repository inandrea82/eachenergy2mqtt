import unittest

from cloud_transactions import CloudTransactionRegistry
from solarman import build_frame, parse_frame


class RetransmissionTests(unittest.TestCase):

    def setUp(self):
        self.registry = CloudTransactionRegistry()
        self.writer = object()
        self.serial = 3523724287

    def frame(self, sequence=187, payload=None):

        if payload is None:
            payload = bytes(23)

        return parse_frame(
            build_frame(
                0x4510,
                sequence,
                self.serial,
                payload
            )
        )

    def test_identical_retransmission(self):

        frame = self.frame()

        first = self.registry.register(
            self.writer, frame
        )

        second = self.registry.register(
            self.writer, frame
        )

        self.assertEqual(first, second)

        self.assertEqual(
            len(self.registry.reserved_sequences(
                self.writer
            )),
            1
        )

    def test_remapped_retransmission(self):

        frame = self.frame()

        first = self.registry.register(
            self.writer, frame, excluded={187}
        )

        second = self.registry.register(
            self.writer, frame, excluded={187}
        )

        self.assertEqual(first, second)

    def test_different_payload(self):

        first = self.registry.register(
            self.writer, self.frame()
        )

        second = self.registry.register(
            self.writer,
            self.frame(payload=bytes([1]) * 23)
        )

        self.assertNotEqual(
            parse_frame(first)["sequence"],
            parse_frame(second)["sequence"]
        )

    def test_repeated_retransmissions(self):

        frame = self.frame()

        for _ in range(1000):
            self.registry.register(
                self.writer, frame
            )

        self.assertEqual(
            len(self.registry.reserved_sequences(
                self.writer
            )),
            1
        )


if __name__ == "__main__":
    unittest.main()
