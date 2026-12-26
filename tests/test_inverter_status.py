import struct
import unittest

from eachenergy import (
    build_read_status,
    build_solarman_status_read,
    crc16,
    extract_status_response,
)
from solarman import build_frame, parse_frame


STATUS_REQUEST = bytes.fromhex("7e 00 01 00 02 01 02 4a 1c")

# Synthetic fixture, not a capture or proof of PHS6K-M1 compatibility.
# 28 data bytes: state=1, inverter=37.0 C, heatsink=20.9 C.
STATUS_RESPONSE = bytes.fromhex(
    "7e 00 01 00 1e 01 02 00 01 "
    "00 00 00 00 00 00 00 00 00 00 00 00 "
    "00 00 00 00 00 00 00 00 00 00 "
    "01 72 00 d1 9b 93"
)
STATUS_PAYLOAD = bytes(14) + STATUS_RESPONSE
STATUS_READING = {
    "state": "running",
    "state_raw": 1,
    "inverter_temperature": 37.0,
    "heatsink_temperature": 20.9,
}


def response_frame(native=STATUS_RESPONSE, control=0x1510, payload=None):
    if payload is None:
        payload = bytes(14) + native
    return parse_frame(build_frame(control, 8, 0x01020304, payload))


def changed_response(offset, data):
    raw = bytearray(STATUS_RESPONSE)
    raw[offset:offset + len(data)] = data
    raw[-2:] = struct.pack(">H", crc16(raw[1:-2]))
    return bytes(raw)


class InverterStatusTests(unittest.TestCase):

    def test_exact_status_request(self):
        self.assertEqual(build_read_status(), STATUS_REQUEST)

    def test_exact_solarman_status_request(self):
        expected = bytes.fromhex(
            "a5 18 00 10 45 08 00 04 03 02 01 "
            "02 00 00 00 00 00 00 00 00 00 00 00 00 00 00 "
            "7e 00 01 00 02 01 02 4a 1c 6b 15"
        )
        raw = build_solarman_status_read(0x01020304, 8)
        self.assertEqual(raw, expected)
        frame = parse_frame(raw)
        self.assertEqual(frame["control"], 0x4510)
        self.assertEqual(frame["payload"][15:], STATUS_REQUEST)

    def test_status_and_temperatures(self):
        self.assertEqual(extract_status_response(response_frame()), STATUS_READING)

    def test_negative_temperature(self):
        native = changed_response(31, struct.pack(">hh", -123, -1))
        reading = extract_status_response(response_frame(native))
        self.assertEqual(reading["inverter_temperature"], -12.3)
        self.assertEqual(reading["heatsink_temperature"], -0.1)

    def test_states_preserve_raw_code(self):
        for code, name in (
            (0, "ready"), (1, "running"), (2, "warning"),
            (3, "fault"), (4, "updating"), (5, "off_grid"),
            (7, "ac_coupling"), (0xffff, "unknown"),
        ):
            with self.subTest(code=code):
                native = changed_response(7, struct.pack(">H", code))
                reading = extract_status_response(response_frame(native))
                self.assertEqual(reading["state"], name)
                self.assertEqual(reading["state_raw"], code)

    def test_rejects_wrong_address_function_and_selector(self):
        for offset, value, message in (
            (1, b"\x00\x02", "device address"),
            (5, b"\x03", "query function"),
            (6, b"\x01", "query selector"),
        ):
            with self.subTest(message=message):
                native = changed_response(offset, value)
                with self.assertRaisesRegex(ValueError, message):
                    extract_status_response(response_frame(native))

    def test_rejects_bad_crc(self):
        native = bytearray(STATUS_RESPONSE)
        native[-1] ^= 1
        with self.assertRaisesRegex(ValueError, "CRC mismatch"):
            extract_status_response(response_frame(bytes(native)))

    def test_rejects_invalid_delimiter_and_lengths(self):
        for native in (
            b"\x00" + STATUS_RESPONSE[1:],
            STATUS_RESPONSE[:-1],
            STATUS_RESPONSE + b"\x00",
            changed_response(3, b"\x00\x01"),
            b"",
        ):
            with self.subTest(native=native.hex()):
                with self.assertRaises(ValueError):
                    extract_status_response(response_frame(native))

    def test_rejects_eco_response(self):
        from test_eachenergy import SOLARMAN_RESPONSE
        with self.assertRaisesRegex(ValueError, "query function"):
            extract_status_response(parse_frame(SOLARMAN_RESPONSE))

    def test_rejects_echo_and_all_truncated_data_lengths(self):
        # Valid CRC and consistent length cannot make missing temperatures
        # valid, including a single missing byte immediately before the CRC.
        data = STATUS_RESPONSE[7:-2]
        for size in range(len(data)):
            with self.subTest(data_length=size):
                body = struct.pack(">HHBB", 1, 2 + size, 1, 2) + data[:size]
                native = b"\x7e" + body + struct.pack(">H", crc16(body))
                with self.assertRaisesRegex(ValueError, "Incomplete"):
                    extract_status_response(response_frame(native))

    def test_accepts_additional_status_fields(self):
        body = STATUS_RESPONSE[1:-2] + bytes(8)
        body = body[:2] + struct.pack(">H", len(body) - 4) + body[4:]
        native = b"\x7e" + body + struct.pack(">H", crc16(body))
        self.assertEqual(
            extract_status_response(response_frame(native)),
            {**STATUS_READING, "output_limit": 0, "iso": 0, "warning_code": 0,
             "error_code": 0, "output_limited": 0, "export_limited": 0,
             "export_limit": 0, "power_factor": 0, "generation_hours": 0, "gfci_rms": 0}
        )

    def test_rejects_short_logger_response_and_wrong_outer_control(self):
        for frame, message in (
            (response_frame(payload=bytes(14) + b"\x05\x00"), "05 00"),
            (response_frame(payload=bytes(13)), "header"),
            (response_frame(control=0x4210), "control"),
        ):
            with self.subTest(message=message):
                with self.assertRaisesRegex(ValueError, message):
                    extract_status_response(frame)
