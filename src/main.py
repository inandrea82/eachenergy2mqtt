import asyncio
import logging
import os

from proxy import SolarmanProxy
from bridge import ModbusBridge
from native_client import NativeClient
from poller import NativePoller
from mqtt_publisher import MqttConfig, MqttPublisher
from version import __version__
from cloud_telemetry import CloudTelemetry
from telemetry import TelemetryStore
from eachenergy import QUERY_GROUPS
import simulator_sender


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)

log = logging.getLogger("main")


async def main():

    listen_host = os.environ["LISTEN_HOST"]
    listen_port = int(os.environ["LISTEN_PORT"])

    modbus_host = os.environ["MODBUS_HOST"]
    modbus_port = int(os.environ["MODBUS_PORT"])

    proxy = SolarmanProxy(
        logger_ip=os.environ["LOGGER_IP"],
        serial=int(os.environ["LOGGER_SERIAL"]),
        cloud_host=os.environ["CLOUD_HOST"],
        cloud_port=int(os.environ["CLOUD_PORT"])
    )

    bridge = ModbusBridge(proxy)
    proxy.bridge = bridge

    server = await asyncio.start_server(
        proxy.handle_logger,
        listen_host,
        listen_port
    )

    modbus_server = await asyncio.start_server(
        bridge.handle_client,
        modbus_host,
        modbus_port
    )

    log.info("EACHENERGY2MQTT v%s", __version__)
    log.info("LISTEN: %s:%s", listen_host, listen_port)
    log.info("MODBUS: %s:%s", modbus_host, modbus_port)
    log.info(
        "CLOUD: %s:%s",
        proxy.cloud_host,
        proxy.cloud_port
    )
    log.info("LOGGER: %s", proxy.logger_ip)
    log.info("SERIAL: %s", proxy.serial)

    polling_enabled = (
        os.getenv(
            "NATIVE_POLLING_ENABLED", "false"
        ).lower() == "true"
    )

    extended = polling_enabled and os.getenv("NATIVE_EXTENDED", "false").lower() == "true"
    telemetry = TelemetryStore(QUERY_GROUPS if extended else None)
    poller = None

    if polling_enabled:

        client = NativeClient(
            host=os.getenv(
                "NATIVE_HOST", proxy.logger_ip
            ),
            port=int(os.getenv(
                "NATIVE_PORT", "8899"
            )),
            serial=proxy.serial,
            timeout=float(os.getenv(
                "NATIVE_REQUEST_TIMEOUT", "3"
            )),
            retries=int(os.getenv(
                "NATIVE_REQUEST_RETRIES", "2"
            )),
            retry_delay=float(os.getenv(
                "NATIVE_RETRY_DELAY", "2"
            )),
            reconnect_delay=float(os.getenv(
                "NATIVE_RECONNECT_DELAY", "5"
            )),
            connect_timeout=float(os.getenv(
                "NATIVE_CONNECT_TIMEOUT", "3"
            )),
        )

        poller = NativePoller(
            client,
            interval=float(os.getenv(
                "NATIVE_POLL_INTERVAL", "30"
            )),
            summary_interval=float(os.getenv(
                "NATIVE_SUMMARY_INTERVAL", "60"
            )),
            store=telemetry,
        )

        log.info(
            "NATIVE POLLING ENABLED %s:%s groups=%s",
            client.host,
            client.port,
            ",".join(QUERY_GROUPS[s] for s in telemetry.groups),
        )

    else:
        log.info("NATIVE POLLING DISABLED")

    cloud_telemetry = None
    if os.getenv("CLOUD_TELEMETRY_ENABLED", "false").lower() == "true":
        try:
            cloud_telemetry = CloudTelemetry(
                proxy.serial, telemetry.accept_cloud_reading,
                timezone_name=os.getenv("CLOUD_TELEMETRY_TIMEZONE", "Europe/Rome"),
            )
            proxy.telemetry_observer = cloud_telemetry.offer
        except (ValueError, KeyError):
            log.error("CLOUD TELEMETRY DISABLED: invalid timezone configuration")

    publisher = None
    try:
        mqtt_config = MqttConfig.from_env()
        if mqtt_config is not None:
            publisher = MqttPublisher(telemetry, proxy.serial, mqtt_config)
    except ValueError:
        log.error("MQTT DISABLED: invalid MQTT environment configuration")

    async with server, modbus_server:

        async with asyncio.TaskGroup() as tasks:

            tasks.create_task(
                server.serve_forever()
            )

            tasks.create_task(
                modbus_server.serve_forever()
            )

            if poller is not None:

                tasks.create_task(
                    poller.run()
                )

            if poller is not None and os.getenv(
                "LOCAL_SIMULATOR_ENABLED", "false"
            ).lower() == "true":
                tasks.create_task(simulator_sender.run(telemetry))

            if publisher is not None:
                tasks.create_task(publisher.run())
            if cloud_telemetry is not None:
                tasks.create_task(cloud_telemetry.run())


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
