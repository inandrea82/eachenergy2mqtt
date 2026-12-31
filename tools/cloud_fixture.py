"""Synthetic PHS6K-M1 example shared by the offline lab and decoder tests."""

import struct
from zoneinfo import ZoneInfo

ZONE = ZoneInfo("Europe/Rome")


def synthetic_payload(measured):
    """Synthetic, identity-free fixture using the observed PHS6K-M1 layout."""
    p = bytearray(633)
    p[0] = 1
    p[15:21] = bytes.fromhex("01 00 49 03 00 00")
    p[37:53] = b"EACHENERGY".ljust(16, b" ")
    p[53:69] = b"PHS6K-M1".ljust(16, b" ")
    local = measured.astimezone(ZONE) if measured.tzinfo else measured
    p[165:172] = struct.pack(">HBBBBB", local.year, local.month, local.day,
                              local.hour, local.minute, local.second)
    for offset, value, size, signed in (
        (79, 1, 2, False), (103, 296, 2, True), (105, 142, 2, True),
        (115, 2680, 2, False), (117, 7, 2, False), (119, 1927, 2, False),
        (121, 1750, 2, False), (123, 14, 2, False), (125, 2502, 2, False),
        (127, 5000, 2, False), (129, 100, 2, False), (131, 50000, 2, False),
        (214, 2400, 2, False), (216, 5002, 2, False), (218, 161, 2, True),
        (256, -23390, 4, True), (449, 27810, 4, True),
        (453, 5319, 4, False), (457, 107258, 4, False),
    ):
        p[offset:offset + size] = value.to_bytes(size, "big", signed=signed)
    return p
