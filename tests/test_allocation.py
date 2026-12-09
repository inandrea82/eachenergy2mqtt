import unittest

from transactions import TransactionRegistry


class AllocationTests(unittest.TestCase):

    def setUp(self):
        self.registry = TransactionRegistry()
        self.writer = object()
        self.request = {
            "slave": 1,
            "function": 3,
            "address": 0,
            "count": 1
        }

    def allocate(self, excluded=None):
        return self.registry.allocate(
            self.writer,
            self.request,
            excluded
        )

    def test_unique_sequences(self):

        first = self.allocate()
        second = self.allocate()

        self.assertNotEqual(
            first.sequence,
            second.sequence
        )

    def test_cloud_collision(self):

        transaction = self.allocate(
            excluded={0, 1, 2}
        )

        self.assertEqual(transaction.sequence, 3)

    def test_expired_sequence_not_reused(self):

        first = self.allocate()

        self.registry.expire(
            self.writer, first.sequence
        )

        second = self.allocate()

        self.assertNotEqual(
            first.sequence,
            second.sequence
        )

    def test_sequence_exhaustion(self):

        for _ in range(256):
            self.allocate()

        with self.assertRaises(RuntimeError):
            self.allocate()


if __name__ == "__main__":
    unittest.main()
