"""Exercise the real aiomqtt/paho adapter against a loopback MQTT peer.

No LAN broker, native logger or Home Assistant connection is made.
"""

import asyncio
import json
import struct
import unittest

from mqtt_publisher import MqttConfig, MqttPublisher
from poller import NativePoller
from telemetry import TelemetryStore
from test_cloud_telemetry import MEASURED, decode
from test_mqtt import until
from test_poller import GroupClient


def packet(header, body):
    length = len(body)
    remaining = bytearray()
    while True:
        value = length % 128
        length //= 128
        remaining.append(value | (128 if length else 0))
        if not length:
            break
    return bytes([header]) + bytes(remaining) + body


def mqtt_string(value):
    raw = value.encode()
    return struct.pack(">H", len(raw)) + raw


def take_string(raw):
    length = int.from_bytes(raw[:2], "big")
    return raw[2:2 + length], raw[2 + length:]


class WirePeer:
    def __init__(self):
        self.connect = None
        self.subscriptions = []
        self.publications = []
        self.disconnected = False
        self.writers = set()
        self.tasks = set()
        self.errors = []

    async def handle(self, reader, writer):
        self.writers.add(writer)
        self.tasks.add(asyncio.current_task())
        try:
            while True:
                header = (await reader.readexactly(1))[0]
                length, multiplier = 0, 1
                for _ in range(4):
                    value = (await reader.readexactly(1))[0]
                    length += (value & 127) * multiplier
                    if not value & 128:
                        break
                    multiplier *= 128
                body = await reader.readexactly(length)
                kind = header >> 4
                if kind == 1:
                    self.connect = body
                    writer.write(b"\x20\x02\x00\x00")
                elif kind == 8:
                    topic, _ = take_string(body[2:])
                    self.subscriptions.append(topic.decode())
                    writer.write(packet(0x90, body[:2] + b"\x01"))
                elif kind == 3:
                    topic, remainder = take_string(body)
                    qos = (header >> 1) & 3
                    if qos == 1:
                        writer.write(packet(0x40, remainder[:2]))
                        remainder = remainder[2:]
                    self.publications.append((topic.decode(), remainder.decode(), qos, bool(header & 1)))
                elif kind == 12:
                    writer.write(b"\xd0\x00")
                elif kind == 14:
                    self.disconnected = True
                    break
                else:
                    raise AssertionError(f"Unexpected MQTT packet type {kind}")
                await writer.drain()
        except asyncio.IncompleteReadError:
            pass
        except Exception as exc:
            self.errors.append(exc)
        finally:
            writer.close()
            await writer.wait_closed()
            self.writers.discard(writer)
            self.tasks.discard(asyncio.current_task())


class MqttWireTests(unittest.TestCase):
    def test_real_client_discovery_qos1_will_and_home_assistant_birth(self):
        self.run_scenario(passive=False)

    def test_real_client_passive_cloud_states_and_birth_without_native_poller(self):
        self.run_scenario(passive=True)

    def run_scenario(self, passive):
        async def scenario():
            peer = WirePeer()
            server = await asyncio.start_server(peer.handle, "127.0.0.1", 0)
            port = server.sockets[0].getsockname()[1]
            if passive:
                store = TelemetryStore()
                store.accept_cloud_reading(decode())
            else:
                poller = NativePoller(GroupClient())
                await poller.poll_once()
                store = poller.store
            publisher = MqttPublisher(store, 987654,
                                      MqttConfig("127.0.0.1", port=port,
                                                 update_interval=0.01, timeout=1))
            task = asyncio.create_task(publisher.run())
            def configs():
                return [p for p in peer.publications if p[0].endswith("/config")]
            def states():
                return [p for p in peer.publications if p[0].endswith("/state")]
            try:
                await until(lambda: len(states()) == 5)
                self.assertEqual(len(configs()), 31)
                self.assertTrue(all(qos == 1 and retain for _, _, qos, retain in configs()))
                self.assertTrue(all(qos == 1 and retain for _, _, qos, retain in states()))
                for _, payload, _, _ in configs():
                    config = json.loads(payload)
                    self.assertNotIn("expire_after", config)
                    self.assertEqual(config["availability"], [{"topic": publisher.availability_topic}])
                self.assertEqual(peer.subscriptions, ["homeassistant/status"])
                self.assertEqual(peer.connect[:7], b"\x00\x04MQTT\x04")
                # Clean session + will present + QoS1 will + retained will.
                self.assertEqual(peer.connect[7], 0x2e)
                client_id, remainder = take_string(peer.connect[10:])
                will_topic, remainder = take_string(remainder)
                will_payload, _ = take_string(remainder)
                self.assertEqual(client_id, b"eachenergy2mqtt_987654")
                self.assertEqual(will_topic.decode(), publisher.availability_topic)
                self.assertEqual(will_payload, b"offline")
                grid = next(json.loads(p) for t, p, _, _ in states() if "/grid/" in t)
                self.assertEqual(grid["values"]["grid_power"], 2339.0 if passive else 1050.0)
                if passive:
                    self.assertTrue(all(json.loads(p)["source"] == "cloud" for _, p, _, _ in states()))
                    self.assertTrue(all(json.loads(p)["last_success"] == MEASURED.isoformat()
                                        for _, p, _, _ in states()))

                # Simulate HA's birth on this isolated peer, never on the LAN.
                for writer in peer.writers:
                    writer.write(packet(0x30, mqtt_string("homeassistant/status") + b"online"))
                    await writer.drain()
                await until(lambda: len(states()) == 10)
                self.assertEqual(len(configs()), 62)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
                await until(lambda: peer.disconnected)
                service = [p for p in peer.publications if p[0] == publisher.availability_topic]
                self.assertEqual(service[-1][1:], ("offline", 1, True))
                self.assertEqual(peer.errors, [])
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                for writer in list(peer.writers):
                    writer.close()
                await asyncio.gather(*peer.tasks, return_exceptions=True)
                server.close()
                await server.wait_closed()

        # aiomqtt uses add_reader/add_writer. Windows' default Proactor loop
        # cannot provide these; select an appropriate loop for this test only.
        with asyncio.Runner(loop_factory=asyncio.SelectorEventLoop) as runner:
            runner.run(scenario())
