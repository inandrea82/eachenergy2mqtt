# eachenergy2mqtt

The **1.0.0-rc2 production candidate** reads the Each Energy PHS6K-M1 through the LSW5BLE logger and publishes to MQTT with Home Assistant Discovery. See [production and migration](docs/PRODUCTION.md), [polling schedule](POLLING.md) and [MQTT freshness](docs/MQTT.md).

The **laboratory** retains the transparent SOLARMAN proxy and passive diagnostics. Tag `v0.4.0-rc6` preserves the previous lab. Plain `docker build` now builds production, while `docker compose -f docker-compose.yml build` targets the lab. Both use Python 3.12 and asyncio.

## Laboratory tests on homeserver
```sh
cd /srv/docker/eachenergy2mqtt
git diff --check
docker compose config --quiet
docker compose build eachenergy2mqtt
docker run --rm --network none -v "$PWD:/project:ro" -w /project -e PYTHONPATH=/project/src eachenergy2mqtt:local python -B -m unittest discover -s tests -v
```
Run `sh tools/test_simulator_tls.sh` for the full suite with temporary certificates. Use Python 3.12 or Docker and install `requirements.txt` in a virtual environment for local development. Deployment and real-device testing require approval.

## Local cloud simulation
See [the offline demo, PCAP reader and MQTT sampling guide](docs/CLOUD_SIMULATOR.md).
