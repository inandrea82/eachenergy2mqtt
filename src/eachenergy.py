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

# Query framing and status field layout reference:
# https://github.com/patsch29/ha-eachenergy/tree/253a2ff4581777f5e951e0d32112b45e1390f920
# Status responses have been observed on PHS6K-M1. Electrical field meanings
# still need real-device comparison. Keep the captured ECO parser separate.
STATUS_QUERY = 0x01
STATUS_SELECTOR = 0x02
STATUS_REQUEST_HEADER = b"\x02" + bytes(14)

QUERY_GROUPS = {
    0x02: "status",
    0x34: "pv",
    0x36: "ac",
    0x09: "grid",
    0x08: "load",
}
QUERY_DATA_LENGTHS = {0x02: 28, 0x34: 16, 0x36: 6, 0x09: 4, 0x08: 48}

INVERTER_STATES = {
    0: "ready",
    1: "running",
    2: "warning",
    3: "fault",
    4: "updating",
    5: "off_grid",
    7: "ac_coupling",
}


def crc16(data):
    return int.from_bytes(modbus_crc(data), "little")


def validate_query_selector(selector):
    if type(selector) is not int or selector not in QUERY_GROUPS:
        raise ValueError("Unsupported read query selector")


def build_read_query(selector):
    # Only the five selected read queries; no function/write-data argument.
    validate_query_selector(selector)
    body = struct.pack(
        ">HHBB", DEVICE_ADDRESS, 2, STATUS_QUERY, selector
    )
    return bytes([START]) + body + struct.pack(">H", crc16(body))


def build_read_status():
    return build_read_query(STATUS_SELECTOR)


def build_solarman_query_read(serial, sequence, selector):
    return build_frame(
        SOLARMAN_REQUEST,
        sequence,
        serial,
        STATUS_REQUEST_HEADER + build_read_query(selector),
    )


def build_solarman_status_read(serial, sequence):
    return build_solarman_query_read(serial, sequence, STATUS_SELECTOR)


def extract_query_response(frame, selector):
    validate_query_selector(selector)

    if frame["control"] != SOLARMAN_RESPONSE:
        raise ValueError("Invalid SOLARMAN response control")

    if len(frame["payload"]) < 14:
        raise ValueError("Invalid SOLARMAN response header")

    raw = frame["payload"][14:]

    if raw == b"\x05\x00":
        raise ValueError("SOLARMAN short response: 05 00")

    if len(raw) < 9:
        raise ValueError("Status frame too short")

    if raw[0] != START:
        raise ValueError("Invalid native delimiter")

    address, length = struct.unpack(">HH", raw[1:5])

    if length < 2 or len(raw) != length + 7:
        raise ValueError("Status frame length mismatch")

    expected_crc = crc16(raw[1:-2])
    received_crc = int.from_bytes(raw[-2:], "big")

    if received_crc != expected_crc:
        raise ValueError(
            f"Native CRC mismatch: {received_crc:04X} != {expected_crc:04X}"
        )

    if address != DEVICE_ADDRESS:
        raise ValueError("Unexpected device address")

    if raw[5] != STATUS_QUERY:
        raise ValueError("Unexpected query function")

    if raw[6] != selector:
        raise ValueError("Unexpected query selector")

    # Do not let fields overlap the CRC or accept a request echo as data.
    if len(raw[7:-2]) < QUERY_DATA_LENGTHS[selector]:
        raise ValueError(f"Incomplete inverter {QUERY_GROUPS[selector]} data")

    def field(offset, size, divisor=1, signed=False):
        return int.from_bytes(raw[offset:offset + size], "big", signed=signed) / divisor

    # All offsets are zero-based from 7E. Layout: PHS6K-M1, two PV inputs
    # and one AC phase. Do not sum unused third-phase/MPPT slots.
    if selector == 0x34:
        reading = {}
        for channel in range(2):
            offset = 7 + channel * 8
            reading[f"pv{channel + 1}_voltage"] = field(offset, 2, 10)
            reading[f"pv{channel + 1}_current"] = field(offset + 2, 2, 10)
            reading[f"pv{channel + 1}_power"] = field(offset + 4, 4, 10)
        reading["pv_power"] = round(reading["pv1_power"] + reading["pv2_power"], 1)
        return reading

    if selector == 0x36:
        return {
            "ac_voltage": field(7, 2, 10),
            "grid_frequency": field(9, 2, 100),
            "ac_current": field(11, 2, 100, signed=True),
        }

    if selector == 0x09:
        feed_power = field(7, 4, 10, signed=True)
        return {
            "grid_feed_power": feed_power,  # Reference: +export / -import.
            "grid_power": -feed_power,  # Application: +import / -export.
        }

    if selector == 0x08:
        return {
            "load_power": field(43, 4, 10, signed=True),
            "load_energy_today": field(47, 4, 1000),
            "load_energy_total": field(51, 4, 1000),
        }

    state = int.from_bytes(raw[7:9], "big")

    return {
        "state": INVERTER_STATES.get(state, "unknown"),
        "state_raw": state,
        "inverter_temperature": int.from_bytes(
            raw[31:33], "big", signed=True
        ) / 10,
        "heatsink_temperature": int.from_bytes(
            raw[33:35], "big", signed=True
        ) / 10,
    }


def extract_status_response(frame):
    return extract_query_response(frame, STATUS_SELECTOR)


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
