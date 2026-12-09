import asyncio
import logging
import os

from proxy import SolarmanProxy
from bridge import ModbusBridge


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

    log.info("EACHENERGY2MQTT v0.2.2-rc3")
    log.info("LISTEN: %s:%s", listen_host, listen_port)
    log.info("MODBUS: %s:%s", modbus_host, modbus_port)
    log.info(
        "CLOUD: %s:%s",
        proxy.cloud_host,
        proxy.cloud_port
    )
    log.info("LOGGER: %s", proxy.logger_ip)
    log.info("SERIAL: %s", proxy.serial)

    async with server, modbus_server:
        await asyncio.gather(
            server.serve_forever(),
            modbus_server.serve_forever()
        )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
