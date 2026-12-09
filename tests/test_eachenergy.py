import unittest

from solarman import parse_frame, build_frame

from eachenergy import (
    build_read_eco,
    parse_native_frame,
    build_solarman_eco_read,
    extract_native_response,
    decode_eco_settings,
)

SERIAL = 3523724287

NATIVE_REQUEST = bytes.fromhex(
    "7e 00 01 00 03 03 00 eb da aa"
)

SOLARMAN_REQUEST = bytes.fromhex(
    "a5 19 00 10 45 08 01 ff c3 07 d2 "
    "02 01 dd 00 00 00 00 00 00 00 00 2a 4c 19 6b "
    "7e 00 01 00 03 03 00 eb da aa e0 15"
)

SOLARMAN_RESPONSE = bytes.fromhex(
    "a5 68 00 10 15 08 0e ff c3 07 d2 "
    "02 01 1d 1a 02 00 3a 00 00 00 0d 32 17 6b "
    "7e 00 01 00 53 03 00 eb "
    "00 00 03 e8 00 00 02 00 "
    "00 01 03 e8 02 00 04 00 "
    "00 00 03 e8 04 00 06 00 "
    "00 01 03 e8 06 00 08 00 "
    "00 00 03 e8 08 00 0a 00 "
    "00 01 03 e8 0a 00 0c 00 "
    "00 00 03 e8 0c 00 0e 00 "
    "00 01 03 e8 0e 00 10 00 "
    "00 00 03 e8 10 00 12 00 "
    "00 01 03 e8 12 00 14 00 "
    "2e c5 23 15"
)


class EachEnergyTests(unittest.TestCase):

    def test_native_request_exact_match(self):
        self.assertEqual(
            build_read_eco(),
            NATIVE_REQUEST
        )

    def test_solarman_request_exact_match(self):
        self.assertEqual(
            build_solarman_eco_read(SERIAL, 0x0108),
            SOLARMAN_REQUEST
        )

    def test_parse_native_request(self):
        frame = parse_native_frame(NATIVE_REQUEST)

        self.assertEqual(frame["address"], 1)
        self.assertEqual(frame["length"], 3)
        self.assertEqual(frame["command"], 3)
        self.assertEqual(frame["parameter"], 0xEB)
        self.assertEqual(frame["crc"], 0xDAAA)
        self.assertEqual(frame["data"], b"")

    def test_parse_solarman_response(self):
        frame = parse_frame(SOLARMAN_RESPONSE)

        self.assertEqual(len(frame["raw"]), 117)
        self.assertEqual(frame["serial"], SERIAL)
        self.assertEqual(frame["control"], 0x1510)
        self.assertEqual(frame["sequence"], 0x0E08)

    def test_native_response(self):
        frame = extract_native_response(
            parse_frame(SOLARMAN_RESPONSE)
        )

        self.assertEqual(frame["address"], 1)
        self.assertEqual(frame["command"], 3)
        self.assertEqual(frame["parameter"], 0xEB)
        self.assertEqual(frame["length"], 83)
        self.assertEqual(frame["crc"], 0x2EC5)
        self.assertEqual(len(frame["data"]), 80)

    def test_decode_eco_groups(self):
        frame = extract_native_response(
            parse_frame(SOLARMAN_RESPONSE)
        )

        groups = decode_eco_settings(frame)

        self.assertEqual(len(groups), 10)

        for index, group in enumerate(groups):
            self.assertEqual(group["group"], index + 1)
            self.assertFalse(group["enabled"])
            self.assertEqual(group["power"], 1000)

            self.assertEqual(
                group["mode"],
                "charge" if index % 2 == 0 else "discharge"
            )

            self.assertEqual(
                group["start"],
                f"{index * 2:02d}:00"
            )

            self.assertEqual(
                group["end"],
                f"{index * 2 + 2:02d}:00"
            )

    def test_invalid_crc(self):
        raw = bytearray(NATIVE_REQUEST)
        raw[-1] ^= 0x01

        with self.assertRaises(ValueError):
            parse_native_frame(bytes(raw))

    def test_invalid_length(self):
        with self.assertRaises(ValueError):
            parse_native_frame(NATIVE_REQUEST[:-1])

    def test_invalid_delimiter(self):
        raw = bytearray(NATIVE_REQUEST)
        raw[0] = 0

        with self.assertRaises(ValueError):
            parse_native_frame(bytes(raw))

    def test_short_solarman_response(self):
        raw = build_frame(
            0x1510,
            0x0400,
            SERIAL,
            bytes(14) + b"\x05\x00"
        )

        with self.assertRaisesRegex(ValueError, "05 00"):
            extract_native_response(parse_frame(raw))

    def test_invalid_eco_parameter(self):
        frame = extract_native_response(
            parse_frame(SOLARMAN_RESPONSE)
        )

        frame["parameter"] = 0xFFFF

        with self.assertRaises(ValueError):
            decode_eco_settings(frame)

    def test_invalid_eco_data_length(self):
        frame = extract_native_response(
            parse_frame(SOLARMAN_RESPONSE)
        )

        frame["data"] = frame["data"][:-1]

        with self.assertRaises(ValueError):
            decode_eco_settings(frame)


if __name__ == "__main__":
    unittest.main()
