"""Issue a private test server certificate without retaining the signing key."""

import argparse
import os
from pathlib import Path
import subprocess
import tempfile

from simulator_sender import HOST, local_ip


def issue(directory, addresses):
    ips = ",".join("IP:" + local_ip(addr) for addr in dict.fromkeys(addresses))
    if not ips:
        raise ValueError("Provide at least one simulator IP")
    directory = Path(directory)
    if directory.exists():
        raise FileExistsError(directory)

    with tempfile.TemporaryDirectory(dir=directory.parent) as temp:
        base = Path(temp)
        public = base / "issued"
        public.mkdir(mode=0o700)

        def openssl(*args):
            subprocess.run(["openssl", *args], cwd=base, check=True)

        def make_key(filename):
            openssl(
                "genpkey",
                "-algorithm",
                "EC",
                "-pkeyopt",
                "ec_paramgen_curve:prime256v1",
                "-out",
                filename,
            )

        make_key("ca.key")
        openssl(
            "req",
            "-new",
            "-x509",
            "-sha256",
            "-days",
            "730",
            "-key",
            "ca.key",
            "-subj",
            "/CN=EachEnergy simulation CA",
            "-out",
            "issued/ca.crt",
            "-addext",
            "basicConstraints=critical,CA:TRUE,pathlen:0",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
            "-addext",
            "subjectKeyIdentifier=hash",
        )
        make_key("issued/server.key")
        openssl(
            "req",
            "-new",
            "-key",
            "issued/server.key",
            "-out",
            "server.csr",
            "-subj",
            "/CN=EachEnergy simulator",
        )
        (base / "extensions").write_text(
            "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\n"
            "extendedKeyUsage=serverAuth\nsubjectKeyIdentifier=hash\n"
            "authorityKeyIdentifier=keyid\nsubjectAltName=" + ips + "\n"
        )
        openssl(
            "x509",
            "-req",
            "-in",
            "server.csr",
            "-CA",
            "issued/ca.crt",
            "-CAkey",
            "ca.key",
            "-CAserial",
            "serial",
            "-CAcreateserial",
            "-days",
            "365",
            "-sha256",
            "-extfile",
            "extensions",
            "-out",
            "issued/server.crt",
        )
        key = public / "server.key"
        if os.geteuid() == 0:
            # Receiver in compose.simulator.yaml runs as 65534:65534.
            os.chown(key, 0, 65534)
        key.chmod(0o440)
        for cert in public.glob("*.crt"):
            cert.chmod(0o444)
        public.rename(directory)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, default=Path(".simulator-tls"))
    parser.add_argument("--ip", action="append", default=[HOST])
    args = parser.parse_args()
    if os.geteuid() != 0:
        parser.error(
            "Eseguire come root per assegnare la chiave al gruppo del ricevitore Docker"
        )
    try:
        issue(args.out, args.ip)
    except FileExistsError:
        parser.error(f"{args.out} già presente, nessuna sovrascrittura")
    print(f"Certificati generati in {args.out}")
