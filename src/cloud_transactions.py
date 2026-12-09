from dataclasses import dataclass

from solarman import (
    build_frame,
    MODBUS_REQUEST,
    MODBUS_RESPONSE
)


@dataclass
class CloudTransaction:
    original_sequence: int
    mapped_sequence: int
    serial: int
    payload: bytes


class CloudTransactionRegistry:

    def __init__(self):
        self.sessions = {}

    def reserved_sequences(self, writer):
        return set(self.sessions.get(writer, {}))

    def register(self, writer, frame, excluded=None):

        if frame["control"] != MODBUS_REQUEST:
            return frame["raw"]

        transactions = self.sessions.setdefault(
            writer, {}
        )

        unavailable = set(transactions)
        unavailable.update(excluded or ())

        original = frame["sequence"]
        sequence = original & 0xFF

        for transaction in transactions.values():

            if (
                transaction.original_sequence == original
                and transaction.serial == frame["serial"]
                and transaction.payload == frame["payload"]
            ):
                return build_frame(
                    frame["control"],
                    (original & 0xFF00)
                    | transaction.mapped_sequence,
                    frame["serial"],
                    frame["payload"]
                )

        if sequence in unavailable:

            sequence = next(
                (
                    candidate
                    for candidate in range(256)
                    if candidate not in unavailable
                ),
                None
            )

            if sequence is None:
                raise RuntimeError(
                    "No available cloud sequence"
                )

        transactions[sequence] = CloudTransaction(
            original_sequence=original,
            mapped_sequence=sequence,
            serial=frame['serial'],
            payload=frame['payload']
        )

        if sequence == (original & 0xFF):
            return frame["raw"]

        return build_frame(
            frame["control"],
            (original & 0xFF00) | sequence,
            frame["serial"],
            frame["payload"]
        )

    def restore(self, writer, frame):

        if frame["control"] != MODBUS_RESPONSE:
            return frame["raw"]

        sequence = frame["sequence"] & 0xFF

        transaction = self.sessions.get(
            writer, {}
        ).get(sequence)

        if (
            transaction is None
            or transaction.serial != frame["serial"]
        ):
            return frame["raw"]

        restored = (
            (frame["sequence"] & 0xFF00)
            | (transaction.original_sequence & 0xFF)
        )

        return build_frame(
            frame["control"],
            restored,
            frame["serial"],
            frame["payload"]
        )

    def remove_session(self, writer):
        self.sessions.pop(writer, None)
