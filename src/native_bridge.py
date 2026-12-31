"""Loopback SOLARMAN-wrapped Modbus reads on the poller's native connection."""

import asyncio
from contextlib import asynccontextmanager
from ipaddress import IPv4Address
import logging

from solarman import START, parse_frame

log = logging.getLogger("native_bridge")
# NativeClient.read_modbus validates the matching 23-byte read payload.
READ_HEADER = bytes([START, 23, 0])


class NativeBridge:
    def __init__(self, client):
        self.client = client
        self.busy = False
        self.connections = set()
        self.closing = False

    @asynccontextmanager
    async def listen(self, host, port):
        address = IPv4Address(host)
        if not address.is_loopback:
            raise ValueError("Modbus bridge requires a loopback address")
        listener = await asyncio.start_server(
            self.handle_client, str(address), port, limit=4096,
        )
        try:
            log.info("MODBUS read-only %s", listener.sockets[0].getsockname())
            yield listener
        finally:
            # Python 3.12 waits for active connections in wait_closed().
            self.closing = True
            listener.close()
            await self.close()
            await listener.wait_closed()

    async def handle_client(self, reader, writer):
        task = asyncio.current_task()
        try:
            if self.closing or len(self.connections) >= 8:
                return
            self.connections.add(task)
            while True:
                async with asyncio.timeout(60):
                    header = await reader.readexactly(3)
                    if header != READ_HEADER:
                        raise ValueError("Invalid Modbus read header")
                    frame = parse_frame(header + await reader.readexactly(33))
                # At most one bridge operation queued behind polling. Clients
                # with idle TCP connections never hold the native lock.
                if self.busy:
                    return
                self.busy = True
                try:
                    response = await self.client.read_modbus(frame)
                finally:
                    self.busy = False
                writer.write(response)
                await asyncio.wait_for(writer.drain(), 3)
        except asyncio.IncompleteReadError:
            pass
        except (ValueError, OSError) as exc:
            log.debug("Modbus client disconnected: %s", exc)
        finally:
            self.connections.discard(task)
            writer.close()
            try:
                await asyncio.wait_for(writer.wait_closed(), 2)
            except OSError:
                pass

    async def close(self):
        connections = list(self.connections)
        for task in connections:
            task.cancel()
        await asyncio.gather(*connections, return_exceptions=True)
