import asyncio
from contextlib import redirect_stdout
import io
import os
from pathlib import Path
import shutil
import ssl
import tempfile
import unittest
from unittest.mock import patch

import simulator_sender as sender
from test_simulator_sender import native
from tools import cloud_simulator as sim
from tools.simulator_certs import issue


class ConfigurationTests(unittest.IsolatedAsyncioTestCase):
    async def test_missing_ca_disables_only_sender(self):
        env = {"SIMULATOR_URL": "tls://127.0.0.1:19443"}
        with patch.dict(os.environ, env, clear=True), patch.object(
            sender, "deliver"
        ) as send, self.assertLogs("simulator_sender", level="ERROR"):
            await asyncio.wait_for(sender.run(native()), timeout=2)
            send.assert_not_called()
            with self.assertRaises(ValueError):
                sim.server_context("tls")

    def test_explicit_certs_prevent_plain_fallback(self):
        with patch.dict(
            os.environ, {"SIMULATOR_CA_FILE": "a", "SIMULATOR_KEY_FILE": "b"}
        ):
            with self.assertRaises(ValueError):
                sender.client_context("tcp")
            with self.assertRaises(ValueError):
                sim.server_context("tcp")


@unittest.skipUnless(
    shutil.which("openssl") or os.getenv("SIMULATOR_TEST_CERTS"),
    "TLS fixtures need OpenSSL or SIMULATOR_TEST_CERTS",
)
class TlsTests(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        if os.getenv("SIMULATOR_TEST_CERTS"):
            base = Path(os.environ["SIMULATOR_TEST_CERTS"])
        else:
            tmp = tempfile.TemporaryDirectory()
            cls.addClassCleanup(tmp.cleanup)
            base = Path(tmp.name)
            for name in ("trusted", "other"):
                issue(base / name, ["127.0.0.1"])
        cls.files = {
            "SIMULATOR_CA_FILE": str(base / "trusted/ca.crt"),
            "SIMULATOR_CERT_FILE": str(base / "trusted/server.crt"),
            "SIMULATOR_KEY_FILE": str(base / "trusted/server.key"),
        }
        cls.other = str(base / "other/ca.crt")

    async def exchange(self, host, ca, *, tls12=False):
        cloud = sim.Cloud()
        with patch.dict(os.environ, {**self.files, "SIMULATOR_CA_FILE": ca}):
            server_ctx = sim.server_context("tls")
            client_ctx = sender.client_context("tls")
        self.assertTrue(client_ctx.check_hostname)
        self.assertEqual(client_ctx.verify_mode, ssl.CERT_REQUIRED)
        self.assertEqual(server_ctx.verify_mode, ssl.CERT_NONE)
        self.assertEqual(client_ctx.minimum_version, ssl.TLSVersion.TLSv1_2)
        self.assertEqual(server_ctx.minimum_version, ssl.TLSVersion.TLSv1_2)
        if tls12:
            server_ctx.maximum_version = ssl.TLSVersion.TLSv1_2
        # Avoid noisy asyncio debug traces on expected handshake rejection.
        loop = asyncio.get_running_loop()
        self.addCleanup(loop.set_debug, loop.get_debug())
        loop.set_debug(False)
        server = await asyncio.start_server(
            lambda r, w: sim.receive(r, w, cloud), host, 0, ssl=server_ctx, limit=4096
        )
        async with server:
            addr = server.sockets[0].getsockname()
            with redirect_stdout(io.StringIO()):
                await sender.deliver(sender.snapshot(native()), addr, client_ctx)
        self.assertEqual(cloud.counts, {"accepted": 1})

    async def test_valid_server_without_client_cert(self):
        await self.exchange("127.0.0.1", self.files["SIMULATOR_CA_FILE"])

    async def test_tls12(self):
        await self.exchange("127.0.0.1", self.files["SIMULATOR_CA_FILE"], tls12=True)

    async def test_wrong_ca(self):
        with self.assertRaises(ssl.SSLCertVerificationError):
            await self.exchange("127.0.0.1", self.other)

    async def test_ip_not_in_certificate(self):
        with self.assertRaises(ssl.SSLCertVerificationError):
            await self.exchange("127.0.0.2", self.files["SIMULATOR_CA_FILE"])
