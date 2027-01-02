# pydanfoss-cloud

Pure-Python library for **Danfoss Ally** (unofficial cloud path 1a, local Zigbee tunnel, Tuya cloud
MQTT 2.3 frames, Zigbee2MQTT dialect contract, `danfoss2mqtt` bridge daemon, and
`danfoss-room-coordinator`).

Zero Home Assistant dependency. Powers:
- [`aghulas/danfoss2mqtt`](https://github.com/aghulas/danfoss2mqtt) — Home Assistant Add-ons & standalone Docker bridges
- [`aghulas/ha-danfoss-ally`](https://github.com/aghulas/ha-danfoss-ally) — Home Assistant integration & MQTT Companion v2
- [`aghulas/danfoss-ally-mcp`](https://github.com/aghulas/danfoss-ally-mcp) — MCP server for Danfoss Ally

```mermaid
flowchart LR
    Cloud["Danfoss / Tuya Cloud<br/>(HTTP Path 1a + Cloud MQTT)"] <--> Lib["pydanfoss-cloud"]
    LAN["Ally Gateway<br/>(Local Zigbee Tunnel)"] <--> Lib
    Lib --> D2M["danfoss2mqtt<br/>(Gateway Bridge)"]
    Z2M["Zigbee2MQTT"] --> DRC["danfoss-room-coordinator<br/>(Virtual Rooms & Relays)"]
    Lib --> DRC
```

## Installation

```bash
pip install pydanfoss-cloud               # core (cloud HTTP client, decode, writes, z2m_contract)
pip install "pydanfoss-cloud[mqtt]"       # + paho-mqtt (danfoss2mqtt daemon & Tuya cloud MQTT)
pip install "pydanfoss-cloud[local]"      # + tinytuya (local Zigbee tunnel via Ally gateway)
```

## `danfoss2mqtt` (Gateway Bridge)

```bash
danfoss2mqtt --mqtt-host localhost --base-topic danfoss2mqtt --dry-run
```

- **Regulation descriptor (`bridge/descriptor`)**: retained machine-readable descriptor beside
  `bridge/info` and `bridge/rooms_by_id` (`descriptor.py`). Rooms use `room-<group_id>` keys;
  `write.mqtt_level` marks setpoint & schedule as `user` and other settings as `installer`
  (advisory).
- **Head schedule audit (`bridge/head_schedules`, read-only)**: opt-in (`head_schedule_audit`,
  interval ≥ 60 s, default 900 s). Reads one head per period via the local tunnel (`[local]`) plus
  its cloud schedule; Companion compares them and raises Repairs on drift.
- **Firmware tracking (`bridge/gateways`, `bridge/event`, read-only)**: on by default
  (`firmware_interval`, default 12 h, min 1 h, `0` disables). Polls 3 gateway endpoints + firmware
  message center (every 30 min), caches state in `firmware.json` (`0600`), and emits
  `firmware_changed` events on real version changes. Never triggers updates.

## `danfoss-room-coordinator` (Zigbee2MQTT Coordinator)

Standalone aggregator for heads on Zigbee2MQTT (no Danfoss gateway or cloud). Publishes
`bridge/rooms` and `bridge/heat_demand` on change, flushes Z2M traffic once per `tick_interval_s`
(15 s), and handles idempotent `bridge/request/room/*` commands (keyed by `transaction`).

```bash
danfoss-room-coordinator --source-prefix zigbee2mqtt --base-topic danfoss-rooms --store-path rooms.json
```

### Boiler relays (`bridge/relay_shadow` & `bridge/relays`)

- **Shadow mode (`bridge/relay_shadow`, read-only, on by default)**: reads cloud relays and linked
  rooms from `danfoss2mqtt` (`--relay-shadow-source`) and compares variant rules (`min_rooms_2`,
  `hysteresis`) against reported relay state without sending commands. See
  [`docs/relay-shadow.md`](docs/relay-shadow.md).
- **Zigbee2MQTT relay drive (`relays_z2m`, closed by default)**: drives `014G2479` relays moved to
  Zigbee2MQTT when both `relay_drive` and per-relay `drive` are enabled, with hysteresis, min
  on/off, rate limits, and fail-safe guards. See [`docs/relay-zigbee2mqtt.md`](docs/relay-zigbee2mqtt.md).

### Write stages 2–7 (closed by default)

No head receives `/set` unless its `room_id` is in `armed_rooms` (or armed at runtime when enabled).
**Arming a room is enough to open the request-driven writes** (`room/set-setpoint`,
`room/set-schedule`, `room/set-mode`, `room/set-comfort-setback`, `room/restore-schedule`,
`room/set-settings`); for an unarmed room they are refused with `status: "closed"`. The automatic
loops and `room/hold` additionally need their own flag:

| Flag / Env | Stage & Purpose | Reference |
|---|---|---|
| `--feed-external-sensor` / `DANFOSS_FEED_EXTERNAL_SENSOR` | Stage 3: `014G2480` → `external_measured_room_sensor` feed | — |
| `--mode-change-keeps-schedule` / `DANFOSS_MODE_CHANGE_KEEPS_SCHEDULE` | Stage 4: skip the 7-day rewrite on `setpoint` → `schedule`. Leave off until a supervised trial on your heads confirms that `programming_operation_mode=setpoint` keeps their schedule; off = all 7 days are rewritten | — |
| `--reconcile-drift` / `DANFOSS_RECONCILE_DRIFT` | Stage 5: hourly drift reconciliation (max 3 tries) | — |
| `--feed-load-mean` / `DANFOSS_FEED_LOAD_MEAN` | Stage 6: multi-head `load_room_mean` balancing | — |
| `--enable-holidays` / `DANFOSS_ENABLE_HOLIDAYS` | Stage 7: holiday calendar edge automation | [`docs/holiday-transitions.md`](docs/holiday-transitions.md) |
| `--enable-holds` / `DANFOSS_ENABLE_HOLDS` | Timed room setpoint holds (`room/hold`, max 12 h) | [`docs/room-hold.md`](docs/room-hold.md) |
| `--propagate-window-open` / `DANFOSS_PROPAGATE_WINDOW_OPEN` | Stage 7: cross-room `window_open_external` (30 min safety cap). Not tried on a real head yet; a head with `radiator_covered` true may ignore it and keep heating (listed in `window_blind_heads` of `bridge/rooms`) | — |
| `--detect-schedule-loss` / `--verify-schedule-writes` / `--schedule-day-writes` | Schedule loss watch (read-only), write verification, per-day Z2M 2.14.4+ writes | [`docs/schedule-watch.md`](docs/schedule-watch.md) |

```bash
danfoss-room-coordinator --armed-room room-abcd1234   # or DANFOSS_ARMED_ROOMS / options.json
```

## Security

No credentials or `device_id` are committed to this repository. App-wide `sign_key` and `ch_key`
are built into `install_material.py`; when `device_id` is omitted, `danfoss2mqtt` generates and
persists a dedicated 44-hex `device_id` locally (`0600`).

## License

MIT — see [`LICENSE`](LICENSE).
