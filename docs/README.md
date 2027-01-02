# pydanfoss-cloud Documentation

Technical specifications for the Danfoss Ally cloud protocol, Tuya Cloud MQTT, local Zigbee tunnel,
and the `danfoss-room-coordinator` daemon.

## Cloud & Gateway Protocol (`danfoss2mqtt`)

- [Cloud Protocol (Path 1a)](cloud-protocol.md) — Hardware rules R1–R7, HTTP endpoints, rooms, holidays, message center, firmware tracking, and install material
- [Tuya Cloud MQTT Channel](cloud-mqtt-channel.md) — Protocol 2.3 encrypted frames, validated DP writes, push-read overlay, and link safety
- [Preheat Behaviour](preheat.md) — Attribute `0x0025`, overnight cloud re-imposition, and DP 1 candidate
- [Room Sensor Assignment](sensor-room-assign.md) — Putting/moving `014G2480` room sensors in Tuya rooms
- [Isolated Head Schedule Writes](isolated-head-schedule-writes.md) — Constraints and app capture findings for ungrouped heads

## Zigbee2MQTT Room Coordinator (`danfoss-room-coordinator`)

- [Zigbee2MQTT Parity & Stages](z2m-parity.md) — Cloud/gateway functions vs. standalone coordinator stages 1–7
- [Holiday Transitions](holiday-transitions.md) — Start/end edge tracking and read-back guarantees
- [Room Holds](room-hold.md) — Timed setpoint holds (`room/hold`) and recovery
- [Schedule Watch & Verification](schedule-watch.md) — Schedule-loss detection and per-day writes
- [Boiler Relay Shadow Mode](relay-shadow.md) — Read-only comparison against cloud relays
- [Boiler Relays on Zigbee2MQTT](relay-zigbee2mqtt.md) — Driving `014G2479` relays safely (`relays_z2m`)
