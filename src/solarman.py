import struct


START = 0xA5
END = 0x15

MODBUS_REQUEST = 0x4510
MODBUS_RESPONSE = 0x1510
TELEMETRY = 0x4210


def checksum(data):
    return sum(data) & 0xFF


def modbus_crc(data):
    crc = 0xFFFF

    for byte in data:
        crc ^= byte

        for _ in range(8):
            if crc & 1:
                crc = (crc >> 1) ^ 0xA001
            else:
                crc >>= 1

    return struct.pack("<H", crc)


def build_frame(control, sequence, serial, payload):
    frame = (
        bytes([START])
        + struct.pack("<H", len(payload))
        + struct.pack("<H", control)
        + struct.pack("<H", sequence)
        + struct.pack("<I", serial)
        + payload
    )

    return frame + bytes([checksum(frame[1:]), END])


def parse_frame(frame):
    if len(frame) < 13:
        raise ValueError("Frame too short")

    if frame[0] != START or frame[-1] != END:
        raise ValueError("Invalid frame delimiters")

    length = int.from_bytes(frame[1:3], "little")

    if len(frame) != length + 13:
        raise ValueError("Invalid frame length")

    if checksum(frame[1:-2]) != frame[-2]:
        raise ValueError("Invalid checksum")

    return {
        "control": int.from_bytes(frame[3:5], "little"),
        "sequence": int.from_bytes(frame[5:7], "little"),
        "serial": int.from_bytes(frame[7:11], "little"),
        "payload": frame[11:-2],
        "raw": frame,
    }


def build_modbus_read(serial, sequence, slave,
                      function, address, count):

    if function not in (3, 4):
        raise ValueError("Only read functions allowed")

    if not 1 <= slave <= 247:
        raise ValueError("Invalid slave address")

    if not 1 <= count <= 125:
        raise ValueError("Invalid register count")

    if not 0 <= address <= 65535:
        raise ValueError("Invalid register address")

    if address + count > 65536:
        raise ValueError("Invalid register range")

    rtu = struct.pack(
        ">BBHH", slave, function, address, count
    )

    rtu += modbus_crc(rtu)

    payload = b"\x02" + bytes(14) + rtu

    return build_frame(
        MODBUS_REQUEST,
        sequence,
        serial,
        payload
    )


class FrameParser:

    def __init__(self):
        self.buffer = bytearray()

    def feed(self, data):
        self.buffer.extend(data)
        frames = []

        while self.buffer:
            if self.buffer[0] != START:
                del self.buffer[0]
                continue

            if len(self.buffer) < 3:
                break

            length = int.from_bytes(
                self.buffer[1:3], "little"
            )

            total = length + 13

            if len(self.buffer) < total:
                break

            raw = bytes(self.buffer[:total])

            try:
                frame = parse_frame(raw)
            except ValueError:
                del self.buffer[0]
                continue

            del self.buffer[:total]
            frames.append(frame)

        return frames
