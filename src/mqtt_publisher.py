"""Read-only MQTT telemetry and Home Assistant discovery.

Broker work runs independently from native polling and cloud forwarding.
Retained readings preserve last valid values. Logger connectivity and
per-group timestamps expose freshness without hiding old measurements.
"""

import asyncio
import json
import logging
import math
import os
import ssl
import time
from dataclasses import dataclass, field

from eachenergy import INVERTER_STATES, QUERY_GROUPS
from version import __version__

log = logging.getLogger("mqtt")


def _boolean(value):
    normalized = value.lower()
    if normalized not in ("true", "false", "1", "0", "yes", "no"):
        raise ValueError("Invalid MQTT boolean configuration")
    return normalized in ("true", "1", "yes")


def _prefix(value):
    if not value or any(c in value for c in ("+", "#", "\x00", "\n", "\r")):
        raise ValueError("Invalid MQTT topic prefix")
    if any(not segment for segment in value.split("/")) or value.startswith("$"):
        raise ValueError("Invalid MQTT topic prefix")


@dataclass(frozen=True)
class MqttConfig:
    host: str
    port: int = 1883
    username: str | None = field(default=None, repr=False)
    password: str | None = field(default=None, repr=False)
    topic_prefix: str = "eachenergy2mqtt"
    discovery_prefix: str = "homeassistant"
    discovery_enabled: bool = True
    stale_after: int = 60
    update_interval: float = 5.0
    reconnect_delay: float = 5.0
    timeout: float = 5.0
    keepalive: int = 30
    tls: bool = False

    def __post_init__(self):
        if not self.host or "://" in self.host or "@" in self.host:
            raise ValueError("Invalid MQTT host")
        if not 1 <= self.port <= 65535 or self.keepalive <= 0:
            raise ValueError("Invalid MQTT port or keepalive")
        for value in (self.stale_after, self.update_interval,
                      self.reconnect_delay, self.timeout):
            if not math.isfinite(value) or value <= 0:
                raise ValueError("Invalid MQTT timing")
        if self.password is not None and not self.username:
            raise ValueError("MQTT password requires username")
        _prefix(self.topic_prefix)
        _prefix(self.discovery_prefix)

    @classmethod
    def from_env(cls, env=None):
        env = os.environ if env is None else env
        if not _boolean(env.get("MQTT_ENABLED", "false")):
            return None
        try:
            return cls(
                host=env.get("MQTT_HOST", ""),
                port=int(env.get("MQTT_PORT", "1883")),
                username=env.get("MQTT_USERNAME") or None,
                password=env.get("MQTT_PASSWORD") or None,
                topic_prefix=env.get("MQTT_TOPIC_PREFIX", "eachenergy2mqtt"),
                discovery_prefix=env.get("MQTT_DISCOVERY_PREFIX", "homeassistant"),
                discovery_enabled=_boolean(env.get("MQTT_DISCOVERY_ENABLED", "true")),
                stale_after=int(env.get("MQTT_STALE_AFTER", "60")),
                update_interval=float(env.get("MQTT_UPDATE_INTERVAL", "5")),
                reconnect_delay=float(env.get("MQTT_RECONNECT_DELAY", "5")),
                timeout=float(env.get("MQTT_TIMEOUT", "5")),
                keepalive=int(env.get("MQTT_KEEPALIVE", "30")),
                tls=_boolean(env.get("MQTT_TLS", "false")),
            )
        except (ValueError, TypeError):
            # Do not echo environment values, which may contain credentials.
            raise ValueError("Invalid MQTT configuration; check MQTT environment keys") from None


@dataclass(frozen=True)
class Sensor:
    group: str
    key: str
    name: str
    unit: str | None = None
    device_class: str | None = None
    state_class: str | None = None
    diagnostic: bool = False
    enabled: bool = True


SENSORS = (
    Sensor("status", "state", "Stato inverter", device_class="enum"),
    Sensor("status", "state_raw", "Codice stato inverter", diagnostic=True),
    Sensor("status", "inverter_temperature", "Temperatura inverter", "°C", "temperature", "measurement"),
    Sensor("status", "heatsink_temperature", "Temperatura dissipatore", "°C", "temperature", "measurement", True),
    *(
        Sensor("pv", f"pv{i}_{key}", f"FV{i} {label}", unit, device_class, "measurement")
        for i in (1, 2)
        for key, label, unit, device_class in (
            ("voltage", "tensione", "V", "voltage"),
            ("current", "corrente", "A", "current"),
            ("power", "potenza", "W", "power"),
        )
    ),
    Sensor("pv", "pv_power", "Potenza fotovoltaico", "W", "power", "measurement"),
    Sensor("ac", "ac_voltage", "Tensione AC", "V", "voltage", "measurement"),
    Sensor("ac", "ac_current", "Corrente AC", "A", "current", "measurement"),
    Sensor("ac", "grid_frequency", "Frequenza rete", "Hz", "frequency", "measurement"),
    Sensor("grid", "grid_power", "Potenza rete", "W", "power", "measurement"),
    Sensor("grid", "grid_feed_power", "Potenza rete segno nativo", "W", "power", "measurement", True, False),
    Sensor("load", "load_power", "Potenza carico", "W", "power", "measurement"),
    Sensor("load", "load_energy_today", "Consumo giornaliero", "kWh", "energy", "total_increasing"),
    Sensor("load", "load_energy_total", "Consumo totale", "kWh", "energy", "total_increasing"),
)


# Additional values in the PHS6K-M1 protocol 2.7.6.2. Only physical
# measurements get a statistics class; flags and codes are diagnostics.
def protocol_sensors():
    units = {
        "V": "voltage", "A": "current", "mA": "current", "Hz": "frequency",
        "W": "power", "VA": "apparent_power", "var": "reactive_power",
        "h": "duration", "Ah": None, "%": None,
    }
    fields = {
        "status": [
            ("output_limited", "Limitazione uscita attiva", None),
            ("export_limited", "Limitazione immissione attiva", None),
            ("export_limit", "Limite immissione", "W"),
            ("power_factor", "Fattore di potenza", None),
            ("generation_hours", "Ore di produzione", "h"),
            ("gfci_rms", "Corrente differenziale RMS", "mA"),
        ],
        "ac_power": [
            ("ac_apparent_power", "Potenza apparente AC", "VA"),
            ("ac_active_power", "Potenza attiva AC", "W"),
            ("ac_reactive_power", "Potenza reattiva AC", "var"),
            ("ac_grid_power", "Potenza rete inverter", "W"),
            ("actual_export_power", "Immissione effettiva con segno", "W"),
        ],
        "backup": [
            ("backup_voltage", "Tensione backup", "V"),
            ("backup_current", "Corrente backup", "A"),
            ("backup_frequency", "Frequenza backup", "Hz"),
            ("backup_power", "Potenza backup", "W"),
            ("storage_warning_code", "Codice avviso accumulo", None),
            ("parallel_mode", "Modalità parallela accumulo", None),
        ],
        "production": [("dci", "Corrente continua immessa", "mA")],
        "import": [("monitor_power", "Potenza monitor esterno", "W")],
        "grid": [
            ("grid_feed_current", "Corrente rete con segno", "A"),
            ("feed_limit_raw", "Limite immissione grezzo", None),
            ("parallel_enabled", "Parallelo attivo", None),
            ("parallel_address", "Indirizzo parallelo", None),
        ],
        "load": [
            ("bms_charge_limit", "Limite carica BMS", "A"),
            ("bms_discharge_limit", "Limite scarica BMS", "A"),
            ("inverter_charge_limit", "Limite carica inverter", "A"),
            ("inverter_discharge_limit", "Limite scarica inverter", "A"),
        ],
        "hardware": [
            ("power_hardware", "Hardware di potenza", None),
            ("control_hardware_raw", "Codice hardware di controllo", None),
            ("backup_type", "Tipo backup", None),
            ("secondary_warning", "Avviso secondario", None),
            ("hardware_raw", "Codice hardware", None),
            ("bus_raw", "Tensione bus grezza", None),
        ],
        "equipment": [
            ("safety_version", "Versione norme di sicurezza", None),
            ("can_version", "Versione CAN", None),
            ("language_version", "Versione lingue", None),
            ("module_count", "Numero moduli inverter", None),
            ("generator_enabled", "Interrogazione generatore", None),
            ("strings_enabled", "Interrogazione stringhe", None),
            ("operating_mode", "Modalità operativa", None),
            ("bus_voltage", "Tensione bus", "V"),
        ],
        "inverter": [
            ("machine_type", "Tipo inverter", None),
            ("inverter_firmware", "Firmware inverter", None),
            ("communication_version", "Versione comunicazione", None),
            ("safety_standard", "Codice norma di sicurezza", None),
        ],
        "battery": [
            ("battery_charge_request", "Richiesta carica BMS", None),
            ("battery_error", "Errore batteria", None),
            ("battery_alarm", "Allarme batteria", None),
            ("battery_protection", "Protezione batteria", None),
            ("charge_cutoff", "Tensione fine carica", "V"),
            ("discharge_cutoff", "Tensione fine scarica", "V"),
            ("battery_model_code", "Codice modello batteria", None),
        ],
        "battery_info": [
            ("battery_capacity", "Capacità nominale batteria", "Ah"),
            ("battery_cell_count", "Numero celle", None),
            ("battery_modules", "Numero moduli batteria", None),
            ("cells_per_module", "Celle per modulo", None),
            ("battery_rated_voltage", "Tensione nominale batteria", "V"),
            ("battery_hardware", "Hardware batteria", None),
            ("battery_firmware", "Firmware batteria", None),
            ("battery_vendor", "Produttore batteria", None),
        ],
        "cells": [
            ("cell_voltage_max", "Tensione cella massima", "V"),
            ("cell_voltage_min", "Tensione cella minima", "V"),
            ("cell_voltage_max_id", "Cella con tensione massima", None),
            ("cell_voltage_min_id", "Cella con tensione minima", None),
            ("cell_temp_max_raw", "Temperatura massima celle grezza", None),
            ("cell_temp_min_raw", "Temperatura minima celle grezza", None),
            ("cell_temp_max_id", "Cella più calda", None),
            ("cell_temp_min_id", "Cella più fredda", None),
            ("cluster_mask", "Maschera gruppi batteria", None),
            ("cluster_count", "Gruppi batteria", None),
            ("battery_error_extended", "Errore esteso batteria", None),
            ("battery_update_state", "Stato aggiornamento batteria", None),
            ("battery_update_percent", "Avanzamento aggiornamento batteria", "%"),
        ],
    }
    for group, items in fields.items():
        for key, name, unit in items:
            diagnostic = not unit or group in ("equipment", "battery_info", "cells", "load")
            yield Sensor(group, key, name, unit, units.get(unit),
                         "measurement" if unit and key != "generation_hours" else None,
                         diagnostic=diagnostic)


EXTENDED_SENSORS = (
    *protocol_sensors(),
    Sensor("status", "iso", "Resistenza isolamento", "kΩ", None, "measurement", True),
    Sensor("status", "output_limit", "Limite uscita", "%", None, "measurement", True),
    Sensor("status", "warning_code", "Codice avviso", diagnostic=True),
    Sensor("status", "error_code", "Codice errore", diagnostic=True),
    Sensor("import", "grid_import_power", "Potenza prelevata", "W", "power", "measurement"),
    Sensor("battery", "battery_state", "Stato batteria"),
    Sensor("battery", "battery_state_raw", "Codice stato batteria", diagnostic=True),
    Sensor("battery", "battery_soc", "Carica batteria", "%", "battery", "measurement"),
    Sensor("battery", "battery_soh", "Salute batteria", "%", None, "measurement"),
    Sensor("battery", "battery_voltage", "Tensione batteria", "V", "voltage", "measurement"),
    Sensor("battery", "battery_temperature", "Temperatura batteria", "°C", "temperature", "measurement"),
    Sensor("battery", "battery_current", "Corrente batteria", "A", "current", "measurement"),
    Sensor("battery", "battery_cycles", "Cicli batteria", diagnostic=True),
    Sensor("battery_energy", "battery_power", "Potenza batteria", "W", "power", "measurement"),
    *(Sensor(group, f"{key}_{period}", f"{name} {label}", "kWh", "energy", "total_increasing")
      for group, key, name in (
          ("production", "pv_energy", "Produzione FV"),
          ("production", "grid_export", "Energia immessa"),
          ("import", "grid_import", "Energia prelevata"),
          ("battery_energy", "battery_charge", "Energia caricata"),
          ("battery_energy", "battery_discharge", "Energia scaricata"),
      ) for period, label in (("today", "giornaliera"), ("total", "totale"))),
    Sensor("inverter", "rated_power", "Potenza nominale", "W", "power", diagnostic=True),
    *(Sensor("inverter", key, name, diagnostic=True) for key, name in (
        ("manufacturer", "Produttore"), ("inverter_model", "Modello inverter"),
        ("inverter_serial", "Seriale inverter"), ("firmware_raw", "Codice firmware inverter"),
        ("pv_count", "Ingressi FV"),
    )),
)


class MqttPublisher:

    def __init__(self, store, serial, config, client_factory=None):
        self.store = store
        self.serial = str(serial)
        if not self.serial.isdecimal():
            raise ValueError("Invalid logger serial for MQTT identity")
        self.config = config
        self.device_id = f"eachenergy2mqtt_{self.serial}"
        self.base = f"{config.topic_prefix}/{self.serial}"
        self.availability_topic = f"{self.base}/availability"
        self.logger_status_topic = f"{self.base}/logger/status"
        self.birth_topic = f"{config.discovery_prefix}/status"
        self.client_factory = client_factory or self._make_client
        self.refresh = asyncio.Event()
        self._sent_versions = {}
        self._logger_status = None

    def _make_client(self):
        # Optional at import time: absent/broken MQTT dependencies must not
        # bring down the native client or transparent cloud proxy.
        import aiomqtt

        return aiomqtt.Client(
            self.config.host, self.config.port,
            username=self.config.username, password=self.config.password,
            identifier=self.device_id,
            protocol=aiomqtt.ProtocolVersion.V311, clean_session=True,
            will=aiomqtt.Will(self.availability_topic, "offline", qos=1, retain=True),
            keepalive=self.config.keepalive, timeout=self.config.timeout,
            max_queued_incoming_messages=10,
            max_queued_outgoing_messages=10,
            max_concurrent_outgoing_calls=1,
            tls_context=ssl.create_default_context() if self.config.tls else None,
        )

    def discovery_messages(self):
        device = {
            "identifiers": [self.device_id],
            "name": f"EachEnergy {self.serial}",
            "manufacturer": "Each Energy", "model": "PHS6K-M1",
            "sw_version": __version__,
        }
        selected = {QUERY_GROUPS[s] for s in self.store.groups}
        descriptors = [sensor for sensor in SENSORS if sensor.group in selected]
        if "production" in selected:
            descriptors.extend(s for s in EXTENDED_SENSORS if s.group in selected)
        for group in selected:
            descriptors.extend((
                Sensor(group, f"{group}_data_age", f"{group} età lettura", "s", "duration", "measurement", True, False),
                Sensor(group, f"{group}_last_success", f"{group} ultima lettura", device_class="timestamp", diagnostic=True),
            ))
        for sensor in descriptors:
            diagnostic_value = sensor.key in (
                f"{sensor.group}_data_age", f"{sensor.group}_last_success"
            )
            key = sensor.key.removeprefix(f"{sensor.group}_") if diagnostic_value else sensor.key
            data_topic = "diagnostics" if diagnostic_value else "state"
            template = (
                "{{ value_json['" + key + "'] }}" if diagnostic_value else
                "{{ value_json['values']['" + key + "'] }}"
            )
            if sensor in EXTENDED_SENSORS:
                template = "{{ value_json['values'].get('" + key + "') }}"
            payload = {
                "name": sensor.name, "unique_id": f"{self.device_id}_{sensor.key}",
                "device": device,
                "state_topic": f"{self.base}/{sensor.group}/{data_topic}",
                "value_template": template, "qos": 1,
                "availability": [{"topic": self.availability_topic}],
                "availability_mode": "all", "enabled_by_default": sensor.enabled,
                "origin": {"name": "eachenergy2mqtt", "sw_version": __version__},
            }
            if sensor.unit is not None:
                payload["unit_of_measurement"] = sensor.unit
            if sensor.device_class is not None:
                payload["device_class"] = sensor.device_class
            if sensor.state_class is not None:
                payload["state_class"] = sensor.state_class
            if sensor.diagnostic:
                payload["entity_category"] = "diagnostic"
            if sensor.device_class == "enum":
                payload["options"] = [*INVERTER_STATES.values(), "unknown"]
            topic = f"{self.config.discovery_prefix}/sensor/{self.device_id}/{sensor.key}/config"
            yield topic, payload

        yield f"{self.config.discovery_prefix}/sensor/{self.device_id}/logger_status/config", {
            "name": "Stato connessione logger",
            "unique_id": f"{self.device_id}_logger_status", "device": device,
            "state_topic": self.logger_status_topic,
            "device_class": "enum", "options": ["online", "offline"],
            "entity_category": "diagnostic", "qos": 1,
            "availability": [{"topic": self.availability_topic}],
            "availability_mode": "all",
            "origin": {"name": "eachenergy2mqtt", "sw_version": __version__},
        }
        yield f"{self.config.discovery_prefix}/sensor/{self.device_id}/last_reading/config", {
            "name": "Data ultima lettura", "unique_id": f"{self.device_id}_last_reading",
            "device": device, "state_topic": f"{self.base}/diagnostics",
            "value_template": "{{ value_json['last_reading'] }}",
            "device_class": "timestamp", "entity_category": "diagnostic", "qos": 1,
            "json_attributes_topic": f"{self.base}/diagnostics",
            "availability": [{"topic": self.availability_topic}], "availability_mode": "all",
            "origin": {"name": "eachenergy2mqtt", "sw_version": __version__},
        }

    async def _publish(self, client, topic, payload, retain=True):
        if not isinstance(payload, str):
            payload = json.dumps(payload, allow_nan=False, separators=(",", ":"))
        await client.publish(topic, payload, qos=1, retain=retain,
                             timeout=self.config.timeout)

    async def publish_discovery(self, client):
        if self.config.discovery_enabled:
            for topic, payload in self.discovery_messages():
                await self._publish(client, topic, payload)

    async def publish_snapshot(self, client, force=False):
        for selector, group in self.store.groups.items():
            name = QUERY_GROUPS[selector]
            # Snapshot before awaiting the broker. Polling may finish another
            # reading while a QoS1 acknowledgement is pending.
            version = group.last_success_monotonic
            timestamp = group.last_success.isoformat() if group.last_success else None
            values = dict(group.value) if group.value is not None else None
            source = group.source
            received_at = group.received_at.isoformat() if group.received_at else None
            valid = values is not None and timestamp is not None and version is not None
            if valid and (force or self._sent_versions.get(name) != version):
                await self._publish(client, f"{self.base}/{name}/state", {
                    "values": values, "last_success": timestamp,
                    "source": source, "received_at": received_at,
                })
                self._sent_versions[name] = version
            age = time.monotonic() - version if version is not None else None
            await self._publish(client, f"{self.base}/{name}/diagnostics", {
                "last_success": timestamp,
                "data_age": round(age, 1) if age is not None else None,
                "last_valid_values": values,
                "mapping_status": "provisional",
                "source": source, "received_at": received_at,
            })

        latest = self.store.latest_group
        await self._publish(client, f"{self.base}/diagnostics", {
            "last_reading": latest.last_success.isoformat() if latest else None,
            "source": latest.source if latest else None,
            "received_at": latest.received_at.isoformat() if latest and latest.received_at else None,
        })

        # A recent valid response from any selected query proves that the
        # logger is responding. A failed/stale group must not hide readings
        # or override the evidence of a different successful query. Inspect
        # current versions after broker awaits and concurrent native polling.
        now = time.monotonic()
        responding = any(
            group.value is not None and group.last_success is not None
            and group.last_success_monotonic is not None
            and now - group.last_success_monotonic < self.config.stale_after
            for group in self.store.groups.values()
        )
        if self.store.last_cloud_contact_monotonic is not None:
            responding = responding or now - self.store.last_cloud_contact_monotonic < self.config.stale_after
        status = "online" if responding else "offline"
        if force or status != self._logger_status:
            await self._publish(client, self.logger_status_topic, status)
            self._logger_status = status

    async def _listen(self, client):
        async for message in client.messages:
            if str(message.topic) == self.birth_topic and message.payload == b"online":
                self.refresh.set()
        raise ConnectionError("MQTT message stream closed")

    async def _updates(self, client):
        force = True
        while True:
            if force:
                await self.publish_discovery(client)
            await self.publish_snapshot(client, force=force)
            if force:
                await self._publish(client, self.availability_topic, "online")
            force = False
            try:
                await asyncio.wait_for(self.refresh.wait(), self.config.update_interval)
            except TimeoutError:
                pass
            else:
                self.refresh.clear()
                force = True

    async def _session(self, client):
        self._sent_versions.clear()
        self._logger_status = None
        self.refresh.clear()
        await self._publish(client, self.availability_topic, "offline")
        await self._publish(client, self.logger_status_topic, "offline")
        for selector in self.store.groups:
            # Remove retained rc1 group availability; discovery now uses only
            # service availability and exposes logger state separately.
            await self._publish(client, f"{self.base}/{QUERY_GROUPS[selector]}/availability", "")
        await client.subscribe(self.birth_topic, qos=1)
        try:
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(self._listen(client))
                tasks.create_task(self._updates(client))
        finally:
            # Clean DISCONNECT does not trigger a last will; send offline
            # explicitly while still inside the connected client context.
            try:
                await asyncio.wait_for(
                    self._publish(client, self.availability_topic, "offline"),
                    timeout=min(2.0, self.config.timeout),
                )
            except (Exception, asyncio.CancelledError):
                pass

    async def run(self):
        while True:
            try:
                async with self.client_factory() as client:
                    log.info("MQTT CONNECTED %s:%s device=%s", self.config.host,
                             self.config.port, self.device_id)
                    await self._session(client)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # This task must never terminate the shared proxy TaskGroup
                # because the broker is unavailable or rejects a publication.
                log.warning("MQTT CONNECTION/PUBLISH FAILED type=%s; retry in %.1fs",
                            type(exc).__name__, self.config.reconnect_delay)
            await asyncio.sleep(self.config.reconnect_delay)
