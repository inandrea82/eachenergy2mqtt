"""Standalone PHS6K-M1 polling, MQTT and optional local read-only bridge."""

import asyncio
from contextlib import AsyncExitStack
import logging
import math
import os
import signal

from eachenergy import QUERY_GROUPS
from mqtt_publisher import MqttConfig, MqttPublisher
from native_bridge import NativeBridge
from native_client import NativeClient
from poller import NativePoller
from version import __version__

log = logging.getLogger("production")


def enabled(key, default=False):
    value = os.getenv(key, str(default)).lower()
    if value not in ("true", "false"):
        raise ValueError(f"{key} must be true or false")
    return value == "true"


def port(key):
    value = int(os.getenv(key, "8899"))
    if not 1 <= value <= 65535:
        raise ValueError(f"Invalid {key}")
    return value


def seconds(key, default):
    value = float(os.getenv(key, str(default)))
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"Invalid {key}")
    return value


def make_poller():
    serial = int(os.environ["LOGGER_SERIAL"])
    host = os.environ["LOGGER_IP"].strip()
    if not host or not 1 <= serial <= 0xFFFFFFFF:
        raise ValueError("Invalid logger configuration")
    client = NativeClient(
        host, port("NATIVE_PORT"), serial,
        timeout=seconds("NATIVE_REQUEST_TIMEOUT", 3),
        connect_timeout=seconds("NATIVE_CONNECT_TIMEOUT", 3),
        retries=int(os.getenv("NATIVE_REQUEST_RETRIES", "2")),
        retry_delay=seconds("NATIVE_RETRY_DELAY", 2),
        reconnect_delay=seconds("NATIVE_RECONNECT_DELAY", 5),
    )
    return NativePoller(
        client, selectors=QUERY_GROUPS,
        interval=seconds("POLL_INTERVAL", 30),
        equipment_interval=seconds("POLL_EQUIPMENT_INTERVAL", 1800),
        daily_interval=seconds("POLL_DAILY_INTERVAL", 86400),
        summary_interval=seconds("LOG_SUMMARY_INTERVAL", 300),
    )


async def main():
    if enabled("MODBUS_WRITE_ENABLED"):
        raise ValueError("Modbus writes are not supported")
    poller = make_poller()
    mqtt = MqttConfig.from_env()
    log.info("EACHENERGY2MQTT v%s native groups=%d", __version__, len(poller.groups))
    async with AsyncExitStack() as stack:
        if enabled("MODBUS_ENABLED", True):
            bridge = NativeBridge(poller.client)
            await stack.enter_async_context(
                bridge.listen(os.getenv("MODBUS_HOST", "127.0.0.1"), port("MODBUS_PORT"))
            )

        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(poller.run())
            if mqtt is not None:
                publisher = MqttPublisher(poller.store, poller.client.serial, mqtt)
                tasks.create_task(publisher.run())
            if enabled("LOCAL_SIMULATOR_ENABLED"):
                import simulator_sender
                tasks.create_task(simulator_sender.run(poller.store))


async def run():
    # Allow the MQTT publisher to publish offline and close the native socket.
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, asyncio.current_task().cancel)
    try:
        await main()
    finally:
        loop.remove_signal_handler(signal.SIGTERM)


if __name__ == "__main__":
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    try:
        asyncio.run(run())
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
