import struct

from solarman import (
    modbus_crc,
    MODBUS_REQUEST,
    MODBUS_RESPONSE
)


def parse_read_request(frame):

    if frame["control"] != MODBUS_REQUEST:
        raise ValueError("Invalid request control")

    payload = frame["payload"]

    if len(payload) != 23 or payload[0] != 2:
        raise ValueError("Invalid request payload")

    rtu = payload[15:]

    if modbus_crc(rtu[:-2]) != rtu[-2:]:
        raise ValueError("Invalid Modbus CRC")

    slave, function, address, count = struct.unpack(
        ">BBHH", rtu[:-2]
    )

    if function not in (3, 4):
        raise ValueError("Only FC03 and FC04 allowed")

    if not 1 <= slave <= 247:
        raise ValueError("Invalid slave")

    if not 1 <= count <= 125:
        raise ValueError("Invalid count")

    if address + count > 65536:
        raise ValueError("Invalid register range")

    return {
        "slave": slave,
        "function": function,
        "address": address,
        "count": count,
    }


def extract_response(frame, request):

    if frame["control"] != MODBUS_RESPONSE:
        return None

    payload = frame["payload"]

    slave = request["slave"]
    function = request["function"]
    count = request["count"]

    # Expected Modbus RTU response sizes.
    sizes = (5 + count * 2, 5)

    for size in sizes:

        if len(payload) < size:
            continue

        rtu = payload[-size:]

        if rtu[0] != slave:
            continue

        if modbus_crc(rtu[:-2]) != rtu[-2:]:
            continue

        if rtu[1] == (function | 0x80) and size == 5:
            return rtu

        if (
            rtu[1] == function
            and rtu[2] == count * 2
            and size == 5 + count * 2
        ):
            return rtu

    return None
