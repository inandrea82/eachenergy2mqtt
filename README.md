# eachenergy2mqtt
Experimental transparent SOLARMAN cloud proxy and local native EACHENERGY reader, intended for MQTT/Home Assistant. MQTT not yet implemented. Inverter PHS6K-M1, logger LSW5BLE. Python 3.12, asyncio, Docker Compose. Current baseline v0.3.0-rc1 on feature/native-polling. See docs for experimental evidence and limitations.

## Tests on homeserver
```sh
cd /srv/docker/eachenergy2mqtt
git diff --check
docker compose config --quiet
docker run --rm --network none -v "$PWD:/project:ro" -w /project -e PYTHONPATH=/project/src python:3.12-alpine python -B -m unittest discover -s tests -v
```
Deploy only after approval: `docker compose up -d --force-recreate eachenergy2mqtt`. Rollback from a clean working tree: `git switch --detach v0.2.2-rc4` then recreate. Windows development: clone, switch feature/native-polling, open VS Code; use Python 3.12 or Docker for tests. Never run real-device integration tests unintentionally.
