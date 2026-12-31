# eachenergy2mqtt
Experimental transparent SOLARMAN cloud proxy and local native EACHENERGY reader with MQTT/Home Assistant discovery. Inverter PHS6K-M1, logger LSW5BLE. Python 3.12, asyncio, Docker Compose. Working candidate v0.4.0-rc6 on feature/native-polling. See the [extended polling schedule](POLLING.md) for the current single-phase profile. See [MQTT configuration and freshness](docs/MQTT.md) and the protocol/development notes for experimental evidence and limitations.

## Tests on homeserver
```sh
cd /srv/docker/eachenergy2mqtt
git diff --check
docker compose config --quiet
docker compose build eachenergy2mqtt
docker run --rm --network none -v "$PWD:/project:ro" -w /project -e PYTHONPATH=/project/src eachenergy2mqtt:local python -B -m unittest discover -s tests -v
```
Deploy only after approval: `docker compose up -d --force-recreate eachenergy2mqtt`. Rollback from a clean working tree: `git switch --detach v0.2.2-rc4` then recreate. Windows development: clone, switch feature/native-polling, open VS Code; use Python 3.12 or Docker for tests and install `requirements.txt` in a virtual environment. Never run real-device integration tests unintentionally.

## Local cloud simulation
See [the offline demo, PCAP reader and MQTT sampling guide](docs/CLOUD_SIMULATOR.md).
