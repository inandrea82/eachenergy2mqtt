import time
from dataclasses import dataclass
from enum import Enum


class TransactionState(Enum):
    PENDING = "pending"
    COMPLETED = "completed"
    EXPIRED = "expired"


@dataclass
class Transaction:

    sequence: int
    request: dict
    created_at: float

    state: TransactionState = TransactionState.PENDING


class TransactionRegistry:

    def __init__(self):
        self.sessions = {}

    def reserve(self, writer, sequence, request):

        if not 0 <= sequence <= 255:
            raise ValueError("Invalid sequence number")

        transactions = self.sessions.setdefault(
            writer, {}
        )

        if sequence in transactions:
            raise ValueError("Sequence already reserved")

        transaction = Transaction(
            sequence=sequence,
            request=request,
            created_at=time.monotonic()
        )

        transactions[sequence] = transaction

        return transaction

    def lookup(self, writer, sequence):

        return self.sessions.get(
            writer, {}
        ).get(sequence)

    def complete(self, writer, sequence):

        transaction = self.lookup(writer, sequence)

        if (
            transaction is not None
            and transaction.state == TransactionState.PENDING
        ):
            transaction.state = TransactionState.COMPLETED

        return transaction

    def expire(self, writer, sequence):

        transaction = self.lookup(writer, sequence)

        if (
            transaction is not None
            and transaction.state == TransactionState.PENDING
        ):
            transaction.state = TransactionState.EXPIRED

        return transaction

    def reserved_sequences(self, writer):

        return set(self.sessions.get(writer, {}))

    def remove_session(self, writer):

        self.sessions.pop(writer, None)

    def allocate(self, writer, request, excluded=None):

        unavailable = self.reserved_sequences(writer)
        unavailable.update(excluded or ())

        for sequence in range(256):

            if sequence not in unavailable:
                return self.reserve(
                    writer, sequence, request
                )

        raise RuntimeError(
            "No available transaction sequence"
        )
