# MQTT and Home Assistant

The v0.4.0-rc1 candidate publishes only the five selected native query groups: status, two PV inputs, single-phase AC, grid meter and load. It adds no inverter commands or writable Home Assistant entities. Electrical field meanings remain experimental; compare with the device/app, especially nonzero daytime PV/current and the state label. Native polling remains every 15 seconds. The cloud proxy is unchanged.

## Configuration

Compose builds a local image containing aiomqtt 2.5.1 and paho-mqtt 2.1.0; dependencies are installed at build time, not on each startup. The build context excludes secrets, captures, Git metadata and tests. Existing host networking and source read-only mount are retained.

Compose enables MQTT to the existing broker at 192.168.1.10:1883. Direct Python execution defaults to MQTT disabled. Optional settings may be supplied through an ignored `.env` beside Compose; see `.env.example`. Never commit credentials or paste full resolved Compose environments into logs.

| Environment variable | Default | Meaning |
| --- | --- | --- |
| MQTT_ENABLED | false in Python, true in Compose | Enable publisher; native polling must also be enabled |
| MQTT_HOST / MQTT_PORT | required in Python; 192.168.1.10 / 1883 in Compose | Existing broker |
| MQTT_USERNAME / MQTT_PASSWORD | empty | Optional broker credentials; separate from SSH credentials |
| MQTT_TOPIC_PREFIX | eachenergy2mqtt | Application namespace |
| MQTT_DISCOVERY_PREFIX | homeassistant | HA discovery namespace and birth topic prefix |
| MQTT_DISCOVERY_ENABLED | true | Publish retained sensor configurations |
| MQTT_STALE_AFTER | 60 seconds | Age at which a query group becomes unavailable |
| MQTT_UPDATE_INTERVAL | 5 seconds | Independent availability/diagnostic check interval |
| MQTT_TIMEOUT | 5 seconds | Bounded broker connection/publication wait |
| MQTT_RECONNECT_DELAY | 5 seconds | Pause after broker failures |
| MQTT_KEEPALIVE | 30 seconds | MQTT keepalive, with retained offline Last Will |
| MQTT_TLS | false | Enable TLS with standard certificate/hostname verification |

The last six timing/discovery options can also be supplied as container environment values when overriding Compose. The publisher does not log username/password or exception text that could include credentials.

## Topics and discovery

For logger `<serial>`, the stable device ID is `eachenergy2mqtt_<serial>`. Topics are:

- `homeassistant/sensor/eachenergy2mqtt_<serial>/<key>/config`: retained QoS1 discovery.
- `eachenergy2mqtt/<serial>/availability`: retained service online/offline; the MQTT Last Will is offline.
- `eachenergy2mqtt/<serial>/<group>/state`: QoS1 JSON containing `values` and original `last_success`; **not retained**.
- `eachenergy2mqtt/<serial>/<group>/availability`: retained group online/offline.
- `eachenergy2mqtt/<serial>/<group>/diagnostics`: retained JSON containing original `last_success`, current `data_age`, `last_valid_values` and `mapping_status: provisional`.

There are 19 reading entities and 10 diagnostics (last-success timestamp and age for each group), grouped under one device. Age diagnostics and the native-sign grid power entity are disabled by default to limit duplicate/noisy entities. All other entities are enabled by default. Numeric units and HA device/state classes are included; load energies use kWh and total_increasing. Grid power is positive for import and negative for export; the optional diagnostic grid_feed_power retains the native/reference sign. AC active power is not inferred from voltage/current. There are no battery, settings, switch, number or command topics.

The publisher subscribes only to `homeassistant/status`. An online HA birth republishes discovery and only still-fresh states. It never interprets MQTT messages as inverter commands. Discovery is also republished on broker reconnect. Stable unique IDs avoid duplicate entities when reconnecting.

## Freshness and failure behavior

Actual sensor states update only after a new successful native reading, or after broker/HA reconnect when that same reading is still fresh. Publishing diagnostics or a failed poll does not refresh sensor expiration. HA sensors require both service and group availability and also have `expire_after=60` by default. State messages are not retained, so a broker replay cannot make an old measurement appear new after HA reload.

Each group expires independently. Missing readings remain unknown/unavailable, never fabricated zero. Retained diagnostics preserve last valid values and timestamps even when the group is stale; age continues increasing while the publisher is running. Diagnostic entities depend only on service availability so a failed logger remains inspectable. Local last-valid readings survive native/broker failures; they are not persisted across process restarts.

Staleness is checked every 5 seconds independently of native retry cycles, so a long failed polling cycle cannot postpone it until the cycle ends. Broker waits are asynchronous and bounded. Connection/publish errors are caught and retried inside the MQTT task, preserving proxy and native polling operation. On clean cancellation the publisher sends retained service offline before disconnect; on crash/network loss the broker's Last Will marks the service offline. Existing logger/Wi-Fi unavailability remains unresolved.

## Validation and Home Assistant

Home Assistant must already have its MQTT integration connected to this broker with discovery enabled and matching prefix. No Home Assistant YAML edits or restart are needed for discovery. A retained discovery message confirmed on the broker does not by itself prove HA has accepted an entity; verify the device under MQTT in HA.

Install requirements in a Python virtual environment before unittest discovery, or build the Compose image and use the read-only, network-isolated test command in README. Automated MQTT tests use fake clients and a loopback MQTT peer with the real aiomqtt/paho adapter. They never connect to the LAN broker or inverter. The loopback test selects a Selector event loop explicitly on Windows; deployment uses Linux asyncio.

Protocol references: [HA MQTT discovery and availability](https://www.home-assistant.io/integrations/mqtt/#mqtt-discovery), [HA MQTT sensor expiration](https://www.home-assistant.io/integrations/sensor.mqtt/#expire_after), [aiomqtt API](https://aiomqtt.bo3hm.com/developer-interface).

## Deployment observation, 2026-12-09

Version v0.4.0-rc1 was deployed to the homeserver at 23:34 CET after all 186 tests passed on Windows and Python3.12/Alpine. An independent subscriber confirmed 29 retained discovery configurations for device `EachEnergy 3523724287` on the real broker, with service online and all five query groups offline. The logger remained unreachable, so no numerical state messages were emitted. This verifies publication and missing-data behavior; live readings and acceptance in the Home Assistant UI remain to be checked after logger recovery. No synthetic sensor values were published. See DEVELOPMENT.md for deployment hashes, backup and evidence locations.
