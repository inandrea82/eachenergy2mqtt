import unittest

from transactions import (
    TransactionRegistry,
    TransactionState
)


class TransactionRegistryTests(unittest.TestCase):

    def setUp(self):
        self.registry = TransactionRegistry()
        self.writer = object()
        self.request = {
            "slave": 1,
            "function": 3,
            "address": 0,
            "count": 1
        }

    def reserve(self):
        return self.registry.reserve(
            self.writer, 187, self.request
        )

    def test_pending_transaction(self):
        transaction = self.reserve()

        self.assertEqual(
            transaction.state,
            TransactionState.PENDING
        )

        self.assertIs(
            self.registry.lookup(self.writer, 187),
            transaction
        )

    def test_duplicate_sequence(self):
        self.reserve()

        with self.assertRaises(ValueError):
            self.reserve()

    def test_completed_transaction(self):
        self.reserve()

        transaction = self.registry.complete(
            self.writer, 187
        )

        self.assertEqual(
            transaction.state,
            TransactionState.COMPLETED
        )

    def test_late_response(self):
        self.reserve()

        self.registry.expire(self.writer, 187)

        transaction = self.registry.lookup(
            self.writer, 187
        )

        self.assertEqual(
            transaction.state,
            TransactionState.EXPIRED
        )

        self.registry.complete(self.writer, 187)

        self.assertEqual(
            transaction.state,
            TransactionState.EXPIRED
        )

    def test_session_isolation(self):
        self.reserve()

        self.assertIsNone(
            self.registry.lookup(object(), 187)
        )

    def test_session_cleanup(self):
        self.reserve()

        self.registry.remove_session(self.writer)

        self.assertIsNone(
            self.registry.lookup(self.writer, 187)
        )

    def test_reserved_sequences(self):
        self.reserve()
        self.registry.expire(self.writer, 187)

        self.assertEqual(
            self.registry.reserved_sequences(self.writer),
            {187}
        )


if __name__ == "__main__":
    unittest.main()
