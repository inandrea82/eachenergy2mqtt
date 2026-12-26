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
    0x06: "ac",
    0x09: "grid",
    0x08: "load",
}
BASE_SELECTORS = tuple(QUERY_GROUPS)
# Read-only field map: patsch29/ha-eachenergy @ 253a2ff, checked on PHS6K-M1.
# 0xB5 (backup) returns a different selector on this device. Do not poll it.
QUERY_GROUPS.update({
    0x03: "production", 0x0A: "import", 0xB0: "battery",
    0xB1: "battery_energy", 0x07: "ac_power", 0xB3: "backup",
    0xD1: "hardware", 0xB6: "cells", 0x05: "equipment", 0xB2: "battery_info", 0x01: "inverter",
})
QUERY_DATA_LENGTHS = {0xD1: 34, 0x07: 20, 0xB3: 16, 0xB6: 22, 0x05: 16, 0xB2: 30,
                      0x01: 58, 0x03: 26, 0x0A: 48, 0xB0: 20, 0xB1: 20,
                      0x02: 28, 0x34: 16, 0x06: 6, 0x09: 4, 0x08: 48}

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
    # Only the selected read queries; no function/write-data argument.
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
    # Each Energy protocol 2.7.6.2. The manual counts bytes from 1.
    # B6 on PHS6K-M1 ends at byte 29 before the CRC (PDF pp. 116-117).
    def uint(offset, size=2):
        return int.from_bytes(raw[offset:offset+size], "big")

    def version(offset):
        return f"{raw[offset]}.{raw[offset+1]}"

    if selector == 0x07:
        return {
            "ac_apparent_power": field(7, 4, 10),
            "ac_active_power": field(11, 4, 10),
            "ac_reactive_power": field(15, 4, 10, signed=True),
            "ac_grid_power": field(19, 4, 10),
            "actual_export_power": field(23, 4, 10, signed=True),
        }
    if selector == 0xB3:
        return {
            "backup_voltage": field(7, 2, 10),
            "backup_frequency": field(9, 2, 100),
            "backup_current": field(11, 2, 100),
            "backup_power": uint(13, 4),
            "storage_warning_code": uint(17, 4),
            "parallel_mode": raw[21],
        }
    if selector == 0xD1:
        return {
            "power_hardware": raw[7:17].split(b"\0")[0].decode("ascii").strip(),
            "control_hardware_raw": uint(25) if uint(25) not in (255, 65535) else None,
            "backup_type": {0: "UPS", 1: "EPS"}.get(uint(27), "unknown"),
            "secondary_warning": uint(29, 4), "hardware_raw": uint(33),
            "bus_raw": uint(35),
        }
    if selector == 0x05:
        return {
            "safety_version": version(9), "can_version": version(11),
            "language_version": version(13), "module_count": uint(15),
            "generator_enabled": raw[18], "strings_enabled": raw[19],
            "operating_mode": {0: "hybrid", 1: "ac_coupled", 2: "backup"}.get(raw[20], "unknown"),
            "bus_voltage": field(21, 2, 10),
        }
    if selector == 0xB2:
        return {
            "battery_capacity": uint(7) or None, "battery_cell_count": uint(9) or None,
            "battery_modules": uint(11) or None, "cells_per_module": uint(13) or None,
            "battery_rated_voltage": uint(15) or None,
            "battery_hardware": version(17) if uint(17) else None,
            "battery_firmware": version(19) if uint(19) else None,
            "battery_vendor": raw[21:37].split(b"\0")[0].decode("ascii").strip() or None,
        }
    if selector == 0xB6:
        cells = uint(7) > 0 and uint(9) > 0 and uint(7) < 65535
        return {
            "cell_voltage_max": field(7, 2, 1000) if cells else None,
            "cell_voltage_min": field(9, 2, 1000) if cells else None,
            "cell_voltage_max_id": uint(11) if cells else None,
            "cell_voltage_min_id": uint(13) if cells else None,
            # The manual does not specify whether -100 precedes scaling.
            "cell_temp_max_raw": uint(15) if cells else None,
            "cell_temp_min_raw": uint(17) if cells else None,
            "cell_temp_max_id": uint(19) if cells else None,
            "cell_temp_min_id": uint(21) if cells else None,
            "cluster_mask": uint(23), "cluster_count": uint(23).bit_count(),
            "battery_error_extended": uint(25), "battery_update_state": raw[27],
            "battery_update_percent": raw[28] if raw[28] <= 100 else None,
        }
    if selector == 0x01:
        def text(offset):
            return raw[offset:offset+16].split(b"\0")[0].decode("ascii").strip()
        return {
            "manufacturer": text(7), "inverter_model": text(23),
            "inverter_serial": text(39), "firmware_raw": raw[56:58].hex(),
            "machine_type": f"0x{raw[55]:02X}", "inverter_firmware": version(56),
            "communication_version": version(58), "safety_standard": uint(60),
            "rated_power": field(62, 2), "pv_count": raw[64],
        }
    if selector == 0x03:
        return {
            "dci": field(7, 2, signed=True),
            "grid_export_today": field(9, 4, 1000),
            "grid_export_total": field(17, 4, 1000),
            "pv_energy_today": field(25, 4, 1000),
            "pv_energy_total": field(29, 4, 1000),
        }
    if selector == 0x0A:
        return {
            **({"monitor_power": field(55, 4, 10)} if len(raw) >= 61 else {}),
            "grid_import_power": field(43, 4, 10, signed=True),
            "grid_import_today": field(47, 4, 1000),
            "grid_import_total": field(51, 4, 1000),
        }
    if selector == 0xB0:
        state = int.from_bytes(raw[7:9], "big")
        soc, voltage, soh = field(9, 2), field(11, 2), field(25, 2)
        # Standby with SOC=255 and zero voltage has no live BMS sample.
        available = voltage > 0 and voltage != 65535 and (state & 7) < 4
        return {
            "battery_state_raw": state,
            "battery_charge_request": (state >> 3) & 3,
            "battery_error": uint(19), "battery_alarm": uint(21),
            "battery_protection": uint(23),
            **({
                "charge_cutoff": field(27, 2, 10) or None,
                "discharge_cutoff": field(29, 2, 10) or None,
                "battery_model_code": uint(31),
            } if len(raw) >= 35 else {}),
            "battery_state": {0: "sleep", 1: "charging", 2: "discharging",
                              3: "idle"}.get(state & 7, "no_battery"),
            "battery_soc": soc if available and soc <= 100 else None,
            "battery_soh": soh if available and soh <= 100 else None,
            "battery_voltage": voltage if available else None,
            "battery_temperature": field(13, 2, 10, signed=True) if available else None,
            "battery_current": field(15, 2, 10, signed=True) if available else None,
            "battery_cycles": field(17, 2) if available else None,
        }
    if selector == 0xB1:
        return {
            "battery_power": field(7, 4, signed=True),
            "battery_charge_today": field(11, 4, 1000),
            "battery_discharge_today": field(15, 4, 1000),
            "battery_charge_total": field(19, 4, 1000),
            "battery_discharge_total": field(23, 4, 1000),
        }
    if selector == 0x34:
        reading = {}
        for channel in range(2):
            offset = 7 + channel * 8
            reading[f"pv{channel + 1}_voltage"] = field(offset, 2, 10)
            reading[f"pv{channel + 1}_current"] = field(offset + 2, 2, 10)
            reading[f"pv{channel + 1}_power"] = field(offset + 4, 4, 10)
        reading["pv_power"] = round(reading["pv1_power"] + reading["pv2_power"], 1)
        return reading

    if selector == 0x06:
        return {
            "ac_voltage": field(7, 2, 10),
            "grid_frequency": field(9, 2, 100),
            "ac_current": field(11, 2, 100, signed=True),
        }

    if selector == 0x09:
        feed_power = field(7, 4, 10, signed=True)
        return {
            **({
                "grid_feed_current": field(11, 2, 10, signed=True),
                "feed_limit_raw": uint(25, 4), "parallel_enabled": uint(29),
                "parallel_address": uint(31) if uint(29) else None,
            } if len(raw) >= 35 else {}),
            "grid_feed_power": feed_power,  # Reference: +export / -import.
            "grid_power": -feed_power,  # Application: +import / -export.
        }

    if selector == 0x08:
        return {
            **({
                "bms_charge_limit": uint(55), "bms_discharge_limit": uint(57),
                "inverter_charge_limit": uint(59), "inverter_discharge_limit": uint(61),
            } if len(raw) >= 65 else {}),
            "load_power": field(43, 4, 10, signed=True),
            "load_energy_today": field(47, 4, 1000),
            "load_energy_total": field(51, 4, 1000),
        }

    state = int.from_bytes(raw[7:9], "big")
    extra = {}
    if len(raw[7:-2]) >= 36:
        extra = {
            "output_limited": uint(9), "export_limited": uint(13),
            "export_limit": uint(15) if uint(15) != 65535 else None,
            "power_factor": field(17, 2, 10000), "generation_hours": uint(19, 4),
            "gfci_rms": uint(27),
            "output_limit": field(11, 2, 100), "iso": field(29, 2),
            "warning_code": int.from_bytes(raw[35:39], "big"),
            "error_code": int.from_bytes(raw[39:43], "big"),
        }
    return {
        **extra,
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
