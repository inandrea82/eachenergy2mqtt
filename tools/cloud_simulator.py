"""Local telemetry receiver. No vendor connections, device commands or MQTT writes."""

import argparse
import asyncio
from collections import Counter, deque
from datetime import datetime, timedelta, timezone
import json
import math
import os
import ssl
import struct
import subprocess
import sys
import time

from cloud_telemetry import decode_cloud_telemetry
from eachenergy import QUERY_GROUPS
from solarman import START, TELEMETRY, build_frame, parse_frame
from tools.cloud_fixture import ZONE, synthetic_payload

from simulator_sender import (
    FIELDS,
    HOST,
    MAX_AGE,
    PERIOD,
    PORT,
    PREFIX,
    endpoint,
    interval,
    local_ip,
)

SERIAL = 123456  # synthetic profile only
PAYLOAD_SIZE = 633
FRAME_SIZE = PAYLOAD_SIZE + 13
FRAME_HEADER = bytes([START]) + PAYLOAD_SIZE.to_bytes(2, "little")


def utcnow():
    return datetime.now(timezone.utc)


class Cloud:
    """One plant in memory. New receipts never advance an old measurement."""

    def __init__(self, period=PERIOD):
        self.period = period
        self.history = deque(maxlen=288)
        self.counts = Counter()
        self.latest = None

    def result(self, status):
        self.counts[status] += 1
        return {"simulation": True, "status": status}

    def accept(self, measured, received, values, source):
        if self.latest is not None:
            if measured < self.latest:
                return self.result("out_of_order")
            if measured == self.latest:
                return self.result(
                    "duplicate" if values == self.history[-1]["values"] else "conflict"
                )
        interval = (measured - self.latest).total_seconds() if self.latest else None
        self.latest = measured
        self.history.append(
            dict(
                source=source,
                measured_at=measured.isoformat(),
                received_at=received.isoformat(),
                values=values,
                interval_s=interval,
            )
        )
        return self.result("accepted")

    def legacy(self, raw, received, *, serial=SERIAL, source="legacy-test"):
        try:
            reading = decode_cloud_telemetry(
                raw, serial, received, time.monotonic(), ZONE
            )
        except (ValueError, OverflowError):
            return self.result("invalid")
        values = {QUERY_GROUPS[k]: v for k, v in reading.groups.items()}
        return self.accept(reading.measured_at, received, values, source)

    def snapshot(self, messages, received, *, source="mqtt"):
        """Keep exactly the common fields, using the oldest group for freshness."""
        if not isinstance(messages, dict):
            return self.result("invalid")
        timestamps = []
        values = {}
        for group, fields in FIELDS.items():
            if group not in messages:
                return self.result("incomplete")
            try:
                doc = messages[group]
                stamp = datetime.fromisoformat(doc["last_success"])
                if stamp.tzinfo is None or stamp > received:
                    return self.result("invalid")
                if (received - stamp).total_seconds() > MAX_AGE:
                    return self.result("stale")
                timestamps.append(stamp.astimezone(timezone.utc))
                values[group] = {}
                for key in fields.split():
                    value = doc["values"][key]
                    if key == "state":
                        if not isinstance(value, str) or not value:
                            return self.result("invalid")
                    elif type(value) not in (int, float) or not math.isfinite(value):
                        return self.result("invalid")
                    values[group][key] = value
            except (KeyError, TypeError, ValueError, OverflowError):
                return self.result("invalid")
        return self.accept(min(timestamps), received, values, source)

    def state(self, now):
        age = (now - self.latest).total_seconds() if self.latest else None
        return dict(
            simulation=True,
            counts=dict(self.counts),
            samples=len(self.history),
            age_s=age,
            stale=age is None or age > self.period + MAX_AGE,
            latest=self.history[-1] if self.history else None,
        )


async def receive(reader, writer, cloud, clock=utcnow, *, allowed_client=HOST):
    """Synthetic legacy frames or local native snapshots in, JSON receipts out."""
    try:
        peer = writer.get_extra_info("peername")
        if not peer or peer[0] != allowed_client:
            return
        while True:
            header = None
            try:
                header = await asyncio.wait_for(reader.readexactly(3), timeout=660)
                if header == FRAME_HEADER and allowed_client == HOST:
                    raw = header + await asyncio.wait_for(
                        reader.readexactly(FRAME_SIZE - len(header)), timeout=5
                    )
                    result = cloud.legacy(raw, clock())
                elif header == PREFIX:
                    try:
                        line = await asyncio.wait_for(
                            reader.readuntil(b"\n"), timeout=5
                        )
                        messages = json.loads(line)
                    except (ValueError, RecursionError, asyncio.LimitOverrunError):
                        result = cloud.result("invalid")
                    else:
                        result = cloud.snapshot(messages, clock(), source="native")

                else:
                    result = cloud.result("bad_header")
            except asyncio.IncompleteReadError as exc:
                if exc.partial or header is not None:
                    cloud.result("truncated")
                break
            writer.write(json.dumps(result).encode() + b"\n")
            await asyncio.wait_for(writer.drain(), timeout=5)
            print(json.dumps({**result, **cloud.state(clock())}), flush=True)
            if header != FRAME_HEADER:
                break
    except (TimeoutError, ConnectionError):
        cloud.result("interrupted")
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except ConnectionError:
            pass


def server_context(scheme):
    cert = os.getenv("SIMULATOR_CERT_FILE")
    key = os.getenv("SIMULATOR_KEY_FILE")
    if scheme == "tcp" and not (cert or key):
        return None
    if scheme != "tls" or not cert or not key:
        raise ValueError(
            "Configure tls://, SIMULATOR_CERT_FILE and SIMULATOR_KEY_FILE together"
        )
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(cert, key)
    return context


async def serve(host, port, allowed_client, period, context=None):
    cloud = Cloud(period)
    server = await asyncio.start_server(
        lambda r, w: receive(r, w, cloud, allowed_client=allowed_client),
        host,
        port,
        ssl=context,
        ssl_handshake_timeout=5 if context else None,
        limit=4096,
    )
    async with server:
        print(
            f"Simulatore {'TLS' if context else 'TCP'} {host}:{server.sockets[0].getsockname()[1]}",
            flush=True,
        )
        await server.serve_forever()


async def demo():
    """Exercise loopback with an accelerated, deterministic clock, including a retry."""
    cloud = Cloud()
    base = datetime(2026, 1, 15, 11, tzinfo=timezone.utc)
    now = base

    async def handler(reader, writer):
        await receive(reader, writer, cloud, lambda: now)

    server = await asyncio.start_server(handler, HOST, 0)
    async with server:
        port = server.sockets[0].getsockname()[1]
        reader, writer = await asyncio.open_connection(HOST, port)
        try:
            for seq, minute in enumerate((0, 5, 5, 10), 1):
                measured = base + timedelta(minutes=minute)
                now = measured + timedelta(seconds=seq)
                writer.write(
                    build_frame(TELEMETRY, seq, SERIAL, synthetic_payload(measured))
                )
                await writer.drain()
                receipt = json.loads(
                    await asyncio.wait_for(reader.readline(), timeout=3)
                )
                expected = "duplicate" if seq == 3 else "accepted"
                if receipt != {"simulation": True, "status": expected}:
                    raise RuntimeError("Ricevuta inattesa nella simulazione")
        finally:
            writer.close()
            await writer.wait_closed()
    return cloud


def records(stream):
    """Classic PCAP only. Do not retain, log or forward capture contents."""
    header = stream.read(24)
    formats = {
        bytes.fromhex("d4c3b2a1"): ("<", 1_000_000),
        bytes.fromhex("a1b2c3d4"): (">", 1_000_000),
        bytes.fromhex("4d3cb2a1"): ("<", 1_000_000_000),
        bytes.fromhex("a1b23c4d"): (">", 1_000_000_000),
    }
    if len(header) != 24 or header[:4] not in formats:
        raise ValueError("Formato non supportato, serve PCAP classico")
    order, unit = formats[header[:4]]
    while block := stream.read(16):
        if len(block) != 16:
            raise ValueError("Intestazione PCAP incompleta")
        seconds, fraction, size, original = struct.unpack(order + "IIII", block)
        if size > min(original, 1_048_576) or fraction >= unit:
            raise ValueError("Record PCAP non valido")
        packet = stream.read(size)
        if len(packet) != size:
            raise ValueError("Record PCAP incompleto")
        yield datetime.fromtimestamp(seconds + fraction / unit, timezone.utc), packet


def archive(stream, history=False):
    """Look for complete frames inside individual records, without TCP reassembly."""
    cloud = Cloud()
    serial = None
    signature = FRAME_HEADER + TELEMETRY.to_bytes(2, "little")
    last = None
    for received, packet in records(stream):
        last = received
        start = 0
        while (pos := packet.find(signature, start)) != -1:
            raw = packet[pos : pos + FRAME_SIZE]
            start = pos + 1
            if len(raw) != FRAME_SIZE:
                cloud.result("truncated")
                break
            try:
                frame = parse_frame(raw)
            except ValueError:
                cloud.result("invalid")
                continue
            start = pos + FRAME_SIZE
            if serial is not None and frame["serial"] != serial:
                cloud.result("other_device")
            elif frame["payload"][0] == 0x81:
                cloud.result("historical")
            else:
                result = cloud.legacy(
                    raw, received, serial=frame["serial"], source="pcap"
                )
                if result["status"] == "accepted":
                    serial = frame["serial"]
    summary = cloud.state(last or utcnow())
    if history:
        summary["history"] = list(cloud.history)
    return summary


def mqtt_snapshot(host, prefix):
    """Read the five retained topics, never issue a command or publish."""
    if (
        not prefix
        or any(c in prefix for c in "#+\0")
        or any(c.isspace() for c in prefix)
    ):
        raise ValueError("Specificare il prefisso MQTT di un solo dispositivo")
    topics = {f"{prefix}/{name}/state": name for name in FIELDS}
    cmd = ["mosquitto_sub", "-h", host, "-W", "6", "-v"]
    for topic in topics:
        cmd.extend(["-t", topic])
    messages = {}
    with subprocess.Popen(cmd, stdout=subprocess.PIPE, text=True) as proc:
        try:
            for line in proc.stdout:
                topic, _, payload = line.partition(" ")
                if topic in topics:
                    messages[topics[topic]] = json.loads(payload)
                if len(messages) == len(topics):
                    break
        finally:
            proc.terminate()
    return messages


def monitor(host, prefix, once):
    cloud = Cloud(interval())
    while True:
        started = time.monotonic()
        try:
            receipt = cloud.snapshot(mqtt_snapshot(host, prefix), utcnow())
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            receipt = cloud.result("input_error")
            print(type(exc).__name__, file=sys.stderr, flush=True)
        print(json.dumps({**receipt, **cloud.state(utcnow())}), flush=True)
        if once:
            return int(receipt["status"] != "accepted")
        time.sleep(max(0, cloud.period - (time.monotonic() - started)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="mode", required=True)
    modes.add_parser("demo", help="Tre letture simulate e un duplicato su TCP locale")
    pcap = modes.add_parser("pcap", help="Analisi locale di una cattura PCAP classica")
    pcap.add_argument("path")
    pcap.add_argument(
        "--history", action="store_true", help="Include le ultime 288 letture"
    )
    tcp = modes.add_parser(
        "serve", help="Ricevitore locale per il polling e le fixture sintetiche"
    )
    tcp.add_argument("--port", type=int)
    mqtt = modes.add_parser(
        "mqtt", help="Simulazione con dati del broker in sola lettura"
    )
    mqtt.add_argument("--host", required=True)
    mqtt.add_argument("--prefix", required=True)
    mqtt.add_argument("--once", action="store_true")
    args = parser.parse_args()
    if args.mode == "pcap":
        try:
            with open(args.path, "rb") as stream:
                summary = archive(stream, args.history)
        except (OSError, ValueError) as exc:
            parser.error(str(exc))
        print(json.dumps(summary))
        return int(not summary["samples"])
    if args.mode == "mqtt" and not args.prefix.rstrip("/"):
        parser.error("Specificare il prefisso di un dispositivo")
    if args.mode == "mqtt":
        return monitor(args.host, args.prefix.rstrip("/"), args.once)
    if args.mode == "demo":
        cloud = asyncio.run(demo())
        return int(cloud.counts != {"accepted": 3, "duplicate": 1})
    try:
        scheme, host, port = endpoint(
            os.getenv("SIMULATOR_LISTEN_URL", f"tcp://{HOST}:{PORT}")
        )
        context = server_context(scheme)
        allowed = local_ip(os.getenv("SIMULATOR_ALLOWED_CLIENT", HOST))
        period = interval()
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    if args.port is not None:
        if not 1 <= args.port <= 65535:
            parser.error("Porta TCP non valida")
        port = args.port
    asyncio.run(serve(host, port, allowed, period, context))


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        pass
