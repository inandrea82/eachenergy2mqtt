# MQTT and Home Assistant

The v0.4.0-rc3 candidate publishes the five selected groups: status, two PV inputs, single-phase AC, grid meter and load, using native reads and the supported passive cloud profile. It adds no inverter commands or writable Home Assistant entities. Electrical field meanings remain experimental; compare with the device/app, especially nonzero daytime PV/current and the state label. Native fallback has a30s interval, with queries postponed while valid data remains recent. Cloud forwarding bytes, routing and ACK behavior remain unchanged.

## Configuration

Compose builds a local image containing aiomqtt2.5.1, paho-mqtt2.1.0 and tzdata2026.6; dependencies are installed at build time, not on each startup. The build context excludes secrets, captures, Git metadata and tests. Existing host networking and source read-only mount are retained.

Compose enables MQTT to the existing broker at 192.168.1.10:1883. Direct Python execution defaults to MQTT disabled. Optional settings may be supplied through an ignored `.env` beside Compose; see `.env.example`. Never commit credentials or paste full resolved Compose environments into logs.

| Environment variable | Default | Meaning |
| --- | --- | --- |
| MQTT_ENABLED | false in Python, true in Compose | Enable publisher; native polling must also be enabled |
| MQTT_HOST / MQTT_PORT | required in Python; 192.168.1.10 / 1883 in Compose | Existing broker |
| MQTT_USERNAME / MQTT_PASSWORD | empty | Optional broker credentials; separate from SSH credentials |
| MQTT_TOPIC_PREFIX | eachenergy2mqtt | Application namespace |
| MQTT_DISCOVERY_PREFIX | homeassistant | HA discovery namespace and birth topic prefix |
| MQTT_DISCOVERY_ENABLED | true | Publish retained sensor configurations |
| MQTT_STALE_AFTER | 60 seconds | Time without any valid query response before logger status becomes offline |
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
- `eachenergy2mqtt/<serial>/<group>/state`: retained QoS1 JSON containing last valid `values`, original measurement `last_success`, `source` (native/cloud) and `received_at`.
- `eachenergy2mqtt/<serial>/logger/status`: retained QoS1 logger `online`/`offline`, exposed as a single diagnostic enum sensor.
- `eachenergy2mqtt/<serial>/<group>/diagnostics`: retained JSON containing original `last_success`, current `data_age`, `last_valid_values` and `mapping_status: provisional`.
- `eachenergy2mqtt/<serial>/diagnostics`: retained latest accepted `last_reading`, `source` and `received_at`; exposed as Data ultima lettura with source/receipt attributes.

There are19 reading entities,10 per-group diagnostics (last-success timestamp and age), one logger status and one global Data ultima lettura timestamp:31 discovery configurations under one device. The global date is the newest accepted measurement; per-group dates remain necessary to inspect partial updates. Age diagnostics and the native-sign grid power entity are disabled by default to limit duplicate/noisy entities. All other entities are enabled by default. Numeric units and HA device/state classes are included; load energies use kWh and total_increasing. Grid power is positive for import and negative for export; the optional diagnostic grid_feed_power retains the native/reference sign. AC active power is not inferred from voltage/current. There are no battery, settings, switch, number or command topics.

The publisher subscribes only to `homeassistant/status`. An online HA birth republishes discovery and the last valid states, including old readings with their original timestamps. It never interprets MQTT messages as inverter commands. Discovery is also republished on broker reconnect. Stable unique IDs avoid duplicate entities when reconnecting. Updated discovery removes rc1 group availability and expiration; obsolete retained group availability topics are cleared on connection.

## Freshness and failure behavior

Sensor states change only after a successful native reading. A failed poll never replaces a measurement with zero, offline or an empty value. There is no sensor expiration and no group availability dependency: readings keep their last values while the logger is offline. All entities still depend on service availability, so a stopped publisher or broken broker connection can make them unavailable through the service Last Will. Logger connectivity is a separate state.

Logger status is online if any selected group has a native response younger than60s or the proxy received valid current cloud telemetry within60s, otherwise offline. A cloud receipt proves communication even when its measurements are older; timestamps continue to expose that age. Missing readings with no previous value remain unknown. Retained states restore the last published values after HA reload, broker reconnect or publisher restart, provided the broker retains its data. Every state includes its original last_success; replay does not claim a new reading. Local poller memory is not persisted across process restarts, so new-process age/last-success diagnostics remain unknown until a valid response arrives. Broker persistence across a broker restart depends on its own configuration.

Compose enables CLOUD_TELEMETRY_ENABLED=true with CLOUD_TELEMETRY_TIMEZONE=Europe/Rome; direct Python execution defaults to passive cloud decoding disabled. Set the timezone to the inverter's clock zone. Only current01 telemetry for the exact documented633-byte PHS6K-M1 profile is accepted; history81 and unsupported layouts are ignored. No automatic clock-offset correction is applied. Newer accepted cloud measurements update the same MQTT sensors; older/equal samples cannot overwrite a more recent native/cloud reading. Each scheduled query is skipped only while its group's measurement age is below30s, with fallback resuming at the earliest group deadline. Repeated receipt cannot extend a measurement deadline. In the examined logs the internal sample time precedes receipt by about two minutes, so those pushes cannot postpone a30s refresh. See PROTOCOL.md for the empirical layout and validation limits.

Logger status is checked every 5 seconds independently of native retry cycles, so a long failed polling cycle cannot postpone it until the cycle ends. Broker waits are asynchronous and bounded. Connection/publish errors are caught and retried inside the MQTT task, preserving proxy and native polling operation. On clean cancellation the publisher sends retained service offline before disconnect; on crash/network loss the broker's Last Will marks the service offline. Existing logger/Wi-Fi unavailability remains unresolved.

## Validation and Home Assistant

Home Assistant must already have its MQTT integration connected to this broker with discovery enabled and matching prefix. No Home Assistant YAML edits or restart are needed for discovery. A retained discovery message confirmed on the broker does not by itself prove HA has accepted an entity; verify the device under MQTT in HA.

Install requirements in a Python virtual environment before unittest discovery, or build the Compose image and use the read-only, network-isolated test command in README. Automated MQTT tests use fake clients and a loopback MQTT peer with the real aiomqtt/paho adapter. They never connect to the LAN broker or inverter. The loopback test selects a Selector event loop explicitly on Windows; deployment uses Linux asyncio.

Protocol references: [HA MQTT discovery and availability](https://www.home-assistant.io/integrations/mqtt/#mqtt-discovery), [HA MQTT sensor expiration](https://www.home-assistant.io/integrations/sensor.mqtt/#expire_after), [aiomqtt API](https://aiomqtt.bo3hm.com/developer-interface).

## Deployment observation, 2026-12-09

Version v0.4.0-rc1 was deployed to the homeserver at 23:34 CET after all 186 tests passed on Windows and Python3.12/Alpine. An independent subscriber confirmed 29 retained discovery configurations for device `EachEnergy 3523724287` on the real broker, with service online and all five query groups offline. The logger remained unreachable, so no numerical state messages were emitted. This verifies publication and missing-data behavior; live readings and acceptance in the Home Assistant UI remain to be checked after logger recovery. No synthetic sensor values were published. See DEVELOPMENT.md for deployment hashes, backup and evidence locations.

## Deployment observation, 2026-12-10

Version v0.4.0-rc2 was applied at08:18 CET after187 tests passed on Windows and Python3.12/Alpine. Startup and the container environment confirm30s polling. A read-only subscriber verified30 retained discovery configurations with service availability only, no sensor expiration and no obsolete retained group availability topics. The publisher was online and logger status offline; native connection timeouts prevented numeric messages in the first40s observation window. Retained numeric publication on the real broker awaits another valid response; its packet policy, preservation and recovery behavior pass isolated regression tests. No measurements were fabricated. See DEVELOPMENT.md for evidence and rollback details.

## Deployment observation, v0.4.0-rc3 (2026-12-10)

Applied at08:44 CET after208 tests passed on Windows and Python3.12/Alpine. A separate subscriber verified31 discovery configurations, five retained real measurement states and the global timestamp with native source at08:45:24 CET. Logger/service were online and three complete cycles respected30s pacing. No post-recreation cloud push was observed in the initial45s broker/log window, so live cloud consumption/deferment still awaits observation. Offline captures and isolated tests verify the scoped decoder, timestamp ordering, history/duplicate rejection and selective fallback. No synthetic measurements were published on the real broker. See DEVELOPMENT.md for hashes, rollback and evidence.

Subsequent observation at08:55:23 confirmed live cloud decoding after logger/cloud reconnection. Its measurement time was08:53:13 CET, approximately131s before receipt. The shared store correctly reported updated_groups=0 because native readings were newer. Thus live parsing and older-data protection are confirmed; that sample cannot exercise postponement of a30s fallback. See DEVELOPMENT.md for the accompanying availability analysis.
