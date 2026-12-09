# Roadmap
- v0.3.0-rc2: stale socket recovery, distinguish connect/read timeout, failure backoff, regression tests; real-device validation.
- v0.3.x: identify read-only native commands for electrical telemetry via verified captures; investigate periodic unavailability separately. ECO is diagnostic, not intended high-rate production polling.
- v0.4: validated telemetry decoding, MQTT discovery and availability/freshness for Home Assistant. Desired power 1–5 s, SOC 10 s, temperatures 30 s, energy 60 s, subject to device capacity.
- v0.5: cloud command firewall, explicit owner consent for writes, bounded expiring single-operation approval, unknown/firmware commands blocked by policy, safe protocol rejection semantics researched first. Preserve telemetry and legitimate ACKs.
- v1.0: enforce proxy routing, prevent direct cloud bypass, operational hardening. No router changes until approved.
