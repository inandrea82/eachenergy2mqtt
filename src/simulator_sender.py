"""One-way telemetry snapshots for the local lab. No vendor protocol or commands."""

import asyncio
from datetime import datetime, timezone
from ipaddress import IPv4Address, IPv4Network
import json
import logging
import os
import re
import ssl
import time

from eachenergy import BASE_SELECTORS, QUERY_GROUPS

log = logging.getLogger("simulator_sender")
HOST = "127.0.0.1"
PORT = 19050
PERIOD = 300
MAX_AGE = 60
PREFIX = b"EE1"
FIELDS = {
    "status": "state state_raw inverter_temperature heatsink_temperature",
    "pv": "pv1_voltage pv1_current pv1_power pv2_voltage pv2_current pv2_power pv_power",
    "ac": "ac_voltage grid_frequency ac_current",
    "grid": "grid_power grid_feed_power",
    "load": "load_power load_energy_today load_energy_total",
}


def local_ip(value):
    """The simulator only exchanges measurements over loopback or a private LAN."""
    ip = IPv4Address(value)
    if ip.is_loopback or any(
        ip in IPv4Network(block)
        for block in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")
    ):
        return str(ip)
    raise ValueError("Expected loopback or a private IPv4 address")


def endpoint(url):
    match = re.fullmatch(r"(tcp|tls)://([0-9.]+):([0-9]{1,5})/?", url)
    if not match or not 1 <= int(match[3]) <= 65535:
        raise ValueError("Use tcp://IP:port or tls://IP:port for the simulator")
    return match[1], local_ip(match[2]), int(match[3])


def client_context(scheme):
    ca = os.getenv("SIMULATOR_CA_FILE")
    if scheme == "tcp" and not ca:
        return None
    if scheme != "tls" or not ca:
        raise ValueError("Configure tls:// and SIMULATOR_CA_FILE together")
    context = ssl.create_default_context(cafile=ca)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    return context


def interval():
    seconds = int(os.getenv("SIMULATOR_INTERVAL_SECONDS", str(PERIOD)))
    if not 1 <= seconds <= 86400:
        raise ValueError("SIMULATOR_INTERVAL_SECONDS must be between 1 and 86400")
    return seconds


def snapshot(store):
    """Copy five complete native groups before yielding to the event loop."""
    now = datetime.now(timezone.utc)
    data = {}
    for selector in BASE_SELECTORS:
        group = store.groups[selector]
        stamp = group.last_success
        age = group.data_age
        if (
            group.source != "native"
            or not group.value
            or stamp is None
            or age is None
            or not 0 <= age <= MAX_AGE
            or not 0 <= (now - stamp).total_seconds() <= MAX_AGE
        ):
            return None
        name = QUERY_GROUPS[selector]
        values = {key: group.value.get(key) for key in FIELDS[name].split()}
        if any(value is None for value in values.values()):
            return None
        data[name] = {"last_success": stamp.isoformat(), "values": values}
    return data


async def deliver(data, address, context=None):
    line = PREFIX + json.dumps(data, allow_nan=False).encode() + b"\n"
    async with asyncio.timeout(5):
        reader, writer = await asyncio.open_connection(*address, limit=512, ssl=context)
        try:
            writer.write(line)
            await writer.drain()
            reply = json.loads(await reader.readline())
            if reply != {"simulation": True, "status": "accepted"}:
                raise ValueError("Unexpected simulator receipt")
        finally:
            writer.close()
            await writer.wait_closed()


async def run(store):
    """Only this task waits on the simulator. Never queue data for later replays."""
    try:
        scheme, host, port = endpoint(
            os.getenv("SIMULATOR_URL", f"tcp://{HOST}:{PORT}")
        )
        context = client_context(scheme)
        period = interval()
    except (ValueError, OSError) as exc:
        log.error(
            "LOCAL SIMULATOR disabled: invalid URL, interval or CA (%s)",
            type(exc).__name__,
        )
        return
    log.info(
        "LOCAL SIMULATOR enabled %s://%s:%d interval=%ds", scheme, host, port, period
    )
    last_sent = None
    waiting = False
    while True:
        started = time.monotonic()
        delay = period
        try:
            data = snapshot(store)
            if data is None:
                if not waiting:
                    log.info("LOCAL SIMULATOR waiting for fresh native groups")
                waiting = True
                delay = min(5, period)
            else:
                waiting = False
                measured = min(
                    datetime.fromisoformat(g["last_success"]) for g in data.values()
                )
                if last_sent is None or measured > last_sent:
                    await deliver(data, (host, port), context)
                    last_sent = measured
                    log.info("LOCAL SIMULATOR accepted groups=%d", len(data))
        except Exception as exc:
            # A lab failure must never tear down main's shared TaskGroup.
            log.warning("LOCAL SIMULATOR failed type=%s", type(exc).__name__)
        await asyncio.sleep(max(0, delay - (time.monotonic() - started)))
