# Protocol evidence
SOLARMAN outer frame: A5, payload length uint16 LE, control uint16 LE, sequence uint16 LE, logger serial uint32 LE, payload, checksum sum(frame[1:-2]) & 255, 15. Total payload+13 bytes. Logger serial LE ff c3 07 d2. Controls logger/cloud: 4110/1110 handshake, 4210/1210 telemetry, 4310/1310 accessory, 4810/1810, 4710/1710 heartbeat, cloud request 4510 / response 1510. Local transaction matching low sequence byte, high byte varies. Cloud transaction remapping and session isolation already implemented. Standard Modbus RTU FC3/4 tests did not yield verified RTU data; 05 00 short responses observed, meaning unknown.

## Verified native ECO read
Cloud portal Read ECO Setting succeeded 2026-12-09 13:40:11. Captured request and response:
```
a5 19 00 10 45 08 01 ff c3 07 d2 02 01 dd 00 00 00 00 00 00 00 00 2a 4c 19 6b 7e 00 01 00 03 03 00 eb da aa e0 15
a5 68 00 10 15 08 0e ff c3 07 d2 02 01 1d 1a 02 00 3a 00 00 00 0d 32 17 6b 7e 00 01 00 53 03 00 eb 00 00 03 e8 00 00 02 00 00 01 03 e8 02 00 04 00 00 00 03 e8 04 00 06 00 00 01 03 e8 06 00 08 00 00 00 03 e8 08 00 0a 00 00 01 03 e8 0a 00 0c 00 00 00 03 e8 0c 00 0e 00 00 01 03 e8 0e 00 10 00 00 00 03 e8 10 00 12 00 00 01 03 e8 12 00 14 00 2e c5 23 15
```
Native frame 7E + address uint16 BE + length uint16 BE (command+parameter+data) + command byte + parameter uint16 BE + data + CRC16/MODBUS transmitted BE, calculated excluding 7E and CRC. Request header 15 bytes, response header 14 bytes. Request command03 parameter00EB address1, CRC DAAA; response CRC2EC5, 80 data bytes, 10 groups >BBHBBBB: enabled, mode (0 charge/1 discharge), watts, start hour/min, end hour/min. All disabled, alternating modes, 1000W, 2h slots. Direct TCP8899 and proxy injection both verified. Header semantics unknown; fixed captured request header works. No verified electrical native commands yet.

## Status query (real responses observed; field meanings provisional)
Local polling first replaced ECO with only the inverter status/temperature query; status is now retained alongside the four selected electrical queries below. Reference: [ha-eachenergy protocol.py](https://github.com/patsch29/ha-eachenergy/blob/253a2ff4581777f5e951e0d32112b45e1390f920/custom_components/eachenergy/protocol.py) and [sensor.py](https://github.com/patsch29/ha-eachenergy/blob/253a2ff4581777f5e951e0d32112b45e1390f920/custom_components/eachenergy/sensor.py), pinned at 253a2ff4581777f5e951e0d32112b45e1390f920. This third-party implementation targets a PHT12K-M1-25A three-phase inverter. Following approved deployment on 2026-12-09 at 22:52 CET, our PHS6K-M1 returned matching status responses with valid lengths/checksums/CRC. This establishes query/response compatibility, not the physical accuracy or semantics of every decoded field.

Fixed native request, address 1:
```
7e 00 01 00 02 01 02 4a 1c
```
Here 0002 is payload length, 01 is the query function and 02 is the one-byte status selector. CRC16/MODBUS 4A1C is transmitted BE and covers 00 01 00 02 01 02. This query family differs from the verified ECO function03/two-byte parameter00EB family; do not pass it through the ECO parser or interpret it as standard Modbus RTU. SOLARMAN control remains 4510/1510. For the query, the 15-byte request header follows the reference (02 + fourteen zeros), rather than the captured ECO header. Header semantics are not established. The response header is 14 bytes as in the reference.

Provisional response fields, zero-based offsets from the native 7E delimiter, excluding the SOLARMAN header:
- 7..8: unsigned BE16 state; 0 ready, 1 running, 2 warning, 3 fault, 4 updating, 5 off_grid, 7 ac_coupling. Unknown codes remain unknown with state_raw preserved.
- 31..32: signed BE16 inverter temperature / 10, degrees Celsius.
- 33..34: signed BE16 heatsink temperature / 10, degrees Celsius.

Accept a reading only after the outer frame checksum, serial/control/sequence match, native length, native CRC, address, function and selector have passed validation, and all three fields are present before the CRC (at least 28 data bytes). A request echo, truncated response or ECO response is not a valid status reading and must not refresh data age. Additional response fields may be present but are not decoded. No guessed unavailable-value sentinels or extra sensor queries are introduced. Captured real responses were 45 native bytes, with length 0x0026 and 36 data bytes; observed state_raw=2 (reference label warning), inverter 28.4-28.5 C, heatsink 12.4 C. The capture also contained short 05 00 replies, which remain invalid readings. Captures are retained outside Git. Comparison with device/app values is still required before treating the field interpretation as validated.

## Selected electrical queries (real responses observed; physical interpretation provisional)
The same pinned reference supplies query selectors 34 (PV), 36 (AC), 09 (external grid meter) and 08 (load). All use function01 and a one-byte selector, address1, length0002, the same request header as status and CRC16/MODBUS transmitted BE. The native builder rejects every selector except 02,34,36,09,08, including device information, energy-only, battery, backup and ECO selectors. It exposes no function or write-data argument.

| Group | Selector | Fields (zero-based offsets from native 7E; end excluded) | Minimum data bytes |
| --- | --- | --- | --- |
| PV | 34 | PV1 V 7:9 BE16 /10, A 9:11 BE16 /10, W 11:15 BE32 /10; PV2 at the same offsets +8 | 16 |
| AC | 36 | L1 V 7:9 BE16 /10, Hz 9:11 BE16 /100, L1 A 11:13 signed BE16 /100 | 6 |
| Grid | 09 | L1 feed W 7:11 signed BE32 /10; grid_feed_power keeps reference sign (+export/-import), grid_power reverses it (+import/-export) | 4 |
| Load | 08 | Total W 43:47 signed BE32 /10; daily kWh 47:51 BE32 /1000; total kWh 51:55 BE32 /1000 | 48 |

The decoder is scoped to PHS6K-M1: only two PV inputs and one AC/grid phase. The PV total sums only PV1 and PV2; unused third MPPT/phase slots are never summed. AC active power is not derived from voltage/current. Load energy is present in the same response as load power and does not add a request. Field completeness is checked before decoding, excluding the native CRC bytes. The expected selector is part of response matching, in addition to serial/control/sequence/address/function/length/checksums. Electrical scale/sign/field meanings remain provisional until compared with real responses and device/app values.

Deployment on 2026-12-09 at 23:13 CET obtained matching real responses for all five selected groups in three complete cycles. Nighttime decoded PV power was zero, AC voltage 242.4-242.9V, frequency 50.01-50.02Hz, grid import/load 976-1011W. Nonzero PV/current scales and the physical sign convention still need device/app comparison. Subsequent logger network unavailability also prevented native TCP connections; this is not evidence that a different protocol command should be guessed.

## Passive cloud telemetry profile (v0.4.0-rc3)

The supported push is control4210 with633 payload bytes, current discriminator01, payload[15]=01, manufacturer EACHENERGY at37:53 and model PHS6K-M1 at53:69 (space padded). Other layouts are ignored. Bytes16:21 vary across captures and are not treated as a fixed signature. Outer delimiter/length/checksum/control/serial are validated before decoding. Historical discriminator81 is ignored even if newly received; it must not replace current values or postpone native reads.

Offsets below are zero-based from the SOLARMAN payload, not the full frame and not the native7E frame. This is a scoped empirical profile, not a general SOLARMAN register map; physical interpretation remains provisional.

| Group | Payload fields |
| --- | --- |
| Status | state79:81 unsigned BE16; inverter103:105 and heatsink105:107 signed BE16 /10 C |
| PV | PV1 V115:117, A117:119, W119:121; PV2 V121:123, A123:125, W125:127; all unsigned BE16 /10. Sum only these two power fields |
| AC | V214:216 unsigned BE16 /10, Hz216:218 unsigned BE16 /100, A218:220 signed BE16 /100 |
| Grid | feed256:260 signed BE32 /10 W; normalized grid power reverses the sign |
| Load | W449:453 signed BE32 /10; daily453:457 and total457:461 unsigned BE32 /1000 kWh |

Cloud PV slots have6 bytes and16-bit power; native query34 slots have8 bytes and32-bit power. They must use separate decoders. No battery, SOC, settings or additional energy sensors are introduced.

Measurement date is payload165:172: BE16 year, month/day/hour/minute/second. No timezone is encoded. Interpret using configurable CLOUD_TELEMETRY_TIMEZONE (Europe/Rome by default), convert to UTC, and keep receipt time separately. Invalid/future dates and ambiguous/nonexistent DST times are rejected. No automatic clock-offset correction is assumed. The examined08:25/08:26 pushes on2026-12-10 repeated sample08:23:36 and included older81 history. Their121/153s sample ages cannot justify postponing a30s native refresh, even though several values agree with nearby native readings. Receipt alone is evidence of communication, not of fresh measurements.

Offline evidence: all73 historical frames passed the expected scope check (28 current decoded,45 historical rejected). Two current frames from the running rc2 logs also decoded. Nearby native readings matched grid2339W and load2781W/day5.319kWh/total107.258kWh; AC50.02Hz/1.61A matched, while voltage differed0.2V over6s. PV decoding gives268.0V/0.7A/192.7W and175.0V/1.4A/250.2W, consistent with daytime production and the observed power balance; synchronized physical validation is still required. Captures/identities remain outside Git; test fixtures are synthetic.

## Earlier telemetry hypotheses (historical analysis, not a general register map)
4210 payload 646 bytes in observed frames (646 may denote full frame length in logs; verify parser). First payload byte 01 current, 81 historical; internal timestamp must prevent stale overwrite. Big endian candidates: AC voltage /10, frequency /100, current /100, signed 32-bit inverter/grid power /10, energy Wh, temperatures /10. Morning examples 096e=241.4V,1386=49.98Hz,01e0=4.8A,00002d00=1152W,ffffda76=-961W,000055dc=2198W,03ce=974Wh,4ba3=19363Wh,1c37=7223Wh likely daily consumption,18e5=6373Wh likely daily purchase,0133=30.7C,00ab=17.1C,0fa2=400.2V. Later 25f4=971.6W,1522=541W,36a6=1399W,ffffdab2=-955W,6068=2468W. Evening examples 000013f8=5112Wh daily production,000015c1=5569Wh total,ffffd81e=-1021W grid,000027e2=1021W load candidate. 0032 twice likely max battery current 50A, NOT SOC; ff possible SOC unavailable sentinel. No offsets verified. Do not publish these as established sensors.
