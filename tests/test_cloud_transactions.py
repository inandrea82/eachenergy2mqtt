import unittest

from cloud_transactions import CloudTransactionRegistry
from solarman import build_frame, parse_frame


class CloudTransactionTests(unittest.TestCase):

    def setUp(self):
        self.registry = CloudTransactionRegistry()
        self.writer = object()
        self.serial = 3523724287

    def frame(self, control=0x4510, sequence=187):
        return parse_frame(
            build_frame(
                control,
                sequence,
                self.serial,
                bytes(23)
            )
        )

    def test_no_collision(self):

        frame = self.frame()

        result = self.registry.register(
            self.writer, frame
        )

        self.assertEqual(result, frame["raw"])

    def test_local_collision(self):

        result = self.registry.register(
            self.writer,
            self.frame(),
            excluded={187}
        )

        mapped = parse_frame(result)

        self.assertNotEqual(
            mapped["sequence"] & 0xFF,
            187
        )

    def test_restore_original_sequence(self):

        result = self.registry.register(
            self.writer,
            self.frame(),
            excluded={187}
        )

        mapped = parse_frame(result)["sequence"]

        response = self.frame(
            control=0x1510,
            sequence=0x0600 | mapped
        )

        restored = parse_frame(
            self.registry.restore(
                self.writer, response
            )
        )

        self.assertEqual(
            restored["sequence"],
            0x06BB
        )

    def test_telemetry_unchanged(self):

        frame = self.frame(control=0x4210)

        self.assertEqual(
            self.registry.restore(
                self.writer, frame
            ),
            frame["raw"]
        )

    def test_ack_unchanged(self):

        frame = self.frame(control=0x1210)

        self.assertEqual(
            self.registry.register(
                self.writer, frame
            ),
            frame["raw"]
        )

    def test_reserved_sequences(self):

        self.registry.register(
            self.writer, self.frame()
        )

        self.assertEqual(
            self.registry.reserved_sequences(
                self.writer
            ),
            {187}
        )

    def test_session_cleanup(self):

        self.registry.register(
            self.writer, self.frame()
        )

        self.registry.remove_session(self.writer)

        self.assertEqual(
            self.registry.reserved_sequences(
                self.writer
            ),
            set()
        )

    def test_exhaustion(self):

        with self.assertRaises(RuntimeError):

            self.registry.register(
                self.writer,
                self.frame(),
                excluded=set(range(256))
            )


if __name__ == "__main__":
    unittest.main()
