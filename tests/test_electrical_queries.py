import struct
import unittest

from eachenergy import (
    QUERY_DATA_LENGTHS,
    QUERY_GROUPS,
    build_read_query,
    build_solarman_query_read,
    crc16,
    extract_query_response,
)
from solarman import build_frame, parse_frame


def native_response(selector, data, address=1, function=1):
    body = struct.pack(">HHBB", address, len(data) + 2, function, selector) + data
    return b"\x7e" + body + struct.pack(">H", crc16(body))


def outer_response(native):
    return parse_frame(build_frame(0x1510, 1, 0x01020304, bytes(14) + native))


def sample_data(selector):
    # Synthetic fixtures. Nonzero unused phase/MPPT slots catch accidental
    # three-phase sums; per-phase load differs from the total on purpose.
    if selector == 0x34:
        return struct.pack(">HHIHHIHHI", 2080, 32, 6501, 1471, 15, 2200,
                           9999, 9999, 1234567)
    if selector == 0x06:
        return struct.pack(">HHhHHhHHh", 2378, 4999, -62,
                           9999, 9999, 999, 8888, 8888, 888)
    if selector == 0x09:
        return struct.pack(">ihihih", -10500, 0, 77777, 0, 88888, 0)
    if selector == 0x08:
        data = bytearray(48)
        data[:4] = struct.pack(">i", 9999)
        data[36:] = struct.pack(">iII", 10401, 11801, 123456789)
        return bytes(data)
    raise ValueError("No fixture for selector")


EXPECTED = {
    0x34: {
        "pv1_voltage": 208.0, "pv1_current": 3.2, "pv1_power": 650.1,
        "pv2_voltage": 147.1, "pv2_current": 1.5, "pv2_power": 220.0,
        "pv_power": 870.1,
    },
    0x06: {"ac_voltage": 237.8, "grid_frequency": 49.99, "ac_current": -0.62},
    0x09: {"grid_feed_power": -1050.0, "grid_power": 1050.0},
    0x08: {"load_power": 1040.1, "load_energy_today": 11.801,
           "load_energy_total": 123456.789},
}


class ElectricalQueryTests(unittest.TestCase):

    def test_exact_native_query_vectors(self):
        vectors = {
            209: "7e0001000201d1d75d",
            5: "7e000100020105885d", 7: "7e00010002010749dc",
            178: "7e0001000201b2fe1d", 179: "7e0001000201b33edc",
            182: "7e0001000201b63d1c",
            1: "7e0001000201014b5c", 3: "7e0001000201038add",
            10: "7e00010002010a8c1d", 176: "7e0001000201b03f9c",
            177: "7e0001000201b1ff5d",
            0x02: "7e 00 01 00 02 01 02 4a 1c",
            0x34: "7e 00 01 00 02 01 34 5c 9c",
            0x06: "7e 00 01 00 02 01 06 89 1d",
            0x09: "7e 00 01 00 02 01 09 8d 5d",
            0x08: "7e 00 01 00 02 01 08 4d 9c",
        }
        self.assertEqual(set(vectors), set(QUERY_GROUPS))
        for selector, vector in vectors.items():
            with self.subTest(selector=selector):
                self.assertEqual(build_read_query(selector), bytes.fromhex(vector))

    def test_solarman_queries_have_only_fixed_read_function_and_selector(self):
        for selector in QUERY_GROUPS:
            with self.subTest(selector=selector):
                frame = parse_frame(build_solarman_query_read(0x01020304, 127, selector))
                self.assertEqual(frame["serial"], 0x01020304)
                self.assertEqual(frame["sequence"], 127)
                self.assertEqual(frame["control"], 0x4510)
                self.assertEqual(frame["payload"][:15], b"\x02" + bytes(14))
                self.assertEqual(frame["payload"][15:22],
                                 bytes.fromhex("7e 00 01 00 02 01") + bytes([selector]))
                self.assertEqual(len(frame["payload"]), 24)

    def test_unselected_and_noninteger_selectors_are_rejected(self):
        for selector in (0x04, 0x36, 0x0B, 0xB4, 0xB7, 0xB5, 0xEB,
                         0, -1, 256, None, True, 2.0, "2"):
            with self.subTest(selector=selector):
                with self.assertRaisesRegex(ValueError, "Unsupported"):
                    build_read_query(selector)
                with self.assertRaisesRegex(ValueError, "Unsupported"):
                    build_solarman_query_read(1, 1, selector)
                with self.assertRaisesRegex(ValueError, "Unsupported"):
                    extract_query_response({}, selector)

    def test_monophase_electrical_fields_and_scales(self):
        for selector, expected in EXPECTED.items():
            with self.subTest(selector=selector):
                frame = outer_response(native_response(selector, sample_data(selector)))
                self.assertEqual(extract_query_response(frame, selector), expected)

    def test_signed_grid_power_import_export_and_zero(self):
        for raw, expected_import in ((-10500, 1050.0), (3250, -325.0), (0, 0.0),
                                     (-2147483648, 214748364.8)):
            with self.subTest(raw=raw):
                frame = outer_response(native_response(9, struct.pack(">i", raw)))
                value = extract_query_response(frame, 9)
                self.assertEqual(value["grid_feed_power"], raw / 10)
                self.assertEqual(value["grid_power"], expected_import)

    def test_load_power_signed_and_energy_unsigned(self):
        data = bytes(36) + struct.pack(">iII", -250, 0xffffffff, 0xffffffff)
        value = extract_query_response(outer_response(native_response(8, data)), 8)
        self.assertEqual(value["load_power"], -25.0)
        self.assertEqual(value["load_energy_today"], 4294967.295)
        self.assertEqual(value["load_energy_total"], 4294967.295)

    def test_zero_electrical_values_are_valid(self):
        for selector in EXPECTED:
            with self.subTest(selector=selector):
                data = bytes(QUERY_DATA_LENGTHS[selector])
                value = extract_query_response(outer_response(native_response(selector, data)), selector)
                self.assertTrue(all(v == 0 for v in value.values()))

    def test_every_truncated_data_length_is_rejected(self):
        for selector in EXPECTED:
            for size in range(QUERY_DATA_LENGTHS[selector]):
                with self.subTest(selector=selector, size=size):
                    frame = outer_response(native_response(selector, bytes(size)))
                    with self.assertRaisesRegex(ValueError, "Incomplete"):
                        extract_query_response(frame, selector)

    def test_wrong_address_function_selector_and_crc(self):
        for selector in EXPECTED:
            data = sample_data(selector)
            wrong_selector = 2 if selector != 2 else 0x34
            native = native_response(selector, data)
            bad_crc = native[:-1] + bytes([native[-1] ^ 1])
            for raw, message in (
                (native_response(selector, data, address=2), "device address"),
                (native_response(selector, data, function=3), "query function"),
                (native_response(wrong_selector, data), "query selector"),
                (bad_crc, "CRC mismatch"),
            ):
                with self.subTest(selector=selector, message=message):
                    with self.assertRaisesRegex(ValueError, message):
                        extract_query_response(outer_response(raw), selector)
