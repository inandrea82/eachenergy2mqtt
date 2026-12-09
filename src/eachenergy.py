import struct
from solarman import build_frame, modbus_crc

START = 0x7E
READ = 0x03
ECO_SETTING = 0x00EB
DEVICE_ADDRESS = 0x0001

SOLARMAN_REQUEST = 0x4510
SOLARMAN_RESPONSE = 0x1510

# Header captured from the successful native cloud request.
NATIVE_REQUEST_HEADER = bytes.fromhex(
    "02 01 dd 00 00 00 00 00 00 00 00 2a 4c 19 6b"
)


def crc16(data):
    return int.from_bytes(modbus_crc(data), "little")


def build_read_eco():
    payload = struct.pack(">BH", READ, ECO_SETTING)

    body = struct.pack(
        ">HH",
        DEVICE_ADDRESS,
        len(payload)
    ) + payload

    return (
        bytes([START])
        + body
        + struct.pack(">H", crc16(body))
    )


def parse_native_frame(raw):
    if len(raw) < 10:
        raise ValueError("Native frame too short")

    if raw[0] != START:
        raise ValueError("Invalid native delimiter")

    address, length = struct.unpack(">HH", raw[1:5])

    if length < 3:
        raise ValueError("Invalid native payload length")

    if len(raw) != length + 7:
        raise ValueError("Native frame length mismatch")

    expected_crc = crc16(raw[1:-2])
    received_crc = int.from_bytes(raw[-2:], "big")

    if received_crc != expected_crc:
        raise ValueError(
            f"Native CRC mismatch: "
            f"{received_crc:04X} != {expected_crc:04X}"
        )

    return {
        "address": address,
        "length": length,
        "command": raw[5],
        "parameter": int.from_bytes(raw[6:8], "big"),
        "data": raw[8:-2],
        "crc": received_crc,
        "raw": raw,
    }


def build_solarman_eco_read(serial, sequence):
    payload = NATIVE_REQUEST_HEADER + build_read_eco()

    return build_frame(
        SOLARMAN_REQUEST,
        sequence,
        serial,
        payload,
    )


def extract_native_response(frame):
    if frame["control"] != SOLARMAN_RESPONSE:
        raise ValueError("Invalid SOLARMAN response control")

    payload = frame["payload"]

    if len(payload) < 14:
        raise ValueError("Invalid SOLARMAN response header")

    content = payload[14:]

    if content == bytes.fromhex("05 00"):
        raise ValueError("SOLARMAN short response: 05 00")

    return parse_native_frame(content)


def decode_eco_settings(frame):
    if frame["address"] != DEVICE_ADDRESS:
        raise ValueError("Unexpected device address")

    if frame["command"] != READ:
        raise ValueError("Unexpected command")

    if frame["parameter"] != ECO_SETTING:
        raise ValueError("Unexpected parameter")

    data = frame["data"]

    if len(data) != 80:
        raise ValueError("Invalid ECO settings length")

    groups = []

    for offset in range(0, len(data), 8):
        enabled, mode, power, sh, sm, eh, em = (
            struct.unpack(
                ">BBHBBBB",
                data[offset:offset + 8]
            )
        )

        groups.append({
            "group": offset // 8 + 1,
            "enabled": bool(enabled),
            "mode": {
                0: "charge",
                1: "discharge"
            }.get(mode, "unknown"),
            "mode_raw": mode,
            "power": power,
            "start": f"{sh:02d}:{sm:02d}",
            "end": f"{eh:02d}:{em:02d}",
        })

    return groups
