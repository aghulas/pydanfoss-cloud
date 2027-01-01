# pydanfoss-cloud

Pure-Python library for **Danfoss Ally** (unofficial cloud path 1a, local Zigbee tunnel, Tuya cloud MQTT 2.3 frames, Zigbee2MQTT dialect contract, and standalone `danfoss2mqtt` bridge daemon).

Zero Home Assistant dependency. Powers:
- [`aghulas/danfoss2mqtt`](https://github.com/aghulas/danfoss2mqtt) — Home Assistant Add-on & standalone Docker bridge
- [`aghulas/ha-danfoss-ally`](https://github.com/aghulas/ha-danfoss-ally) — Home Assistant integration & MQTT Companion v2
- [`aghulas/danfoss-ally-mcp`](https://github.com/aghulas/danfoss-ally-mcp) — MCP server for Danfoss Ally

## Installation

```bash
pip install pydanfoss-cloud               # core (cloud HTTP client, decode, writes, z2m_contract)
pip install "pydanfoss-cloud[mqtt]"       # + paho-mqtt (danfoss2mqtt daemon & Tuya cloud MQTT)
pip install "pydanfoss-cloud[local]"      # + tinytuya (local Zigbee tunnel via Ally gateway)
```

## CLI (`danfoss2mqtt`)

```bash
danfoss2mqtt --mqtt-host localhost --base-topic danfoss2mqtt --dry-run
```

## Regulation descriptor (`bridge/descriptor`)

`danfoss2mqtt` publishes, retained, a machine-readable document saying what it regulates, reads and
writes: `<base_topic>/bridge/descriptor`, with `bridge/info` and `bridge/rooms_by_id` beside it
(`src/pydanfoss_cloud/descriptor.py`; the format is the one of `weishaupt2mqtt`,
`docs/regulation-descriptor.md`). It is conformance level 1 and announces only what the bridge does
today: no write limit, no linked bounds, no per-head switch, no program.

- **Access levels** (`write.mqtt_level`, decided on 2026-12-02): the **setpoint** and the
  **schedule** of a head are for the `user`; **every other setting** is for the `installer`. The
  rule is `descriptor.USER_LEVEL_WRITES` / `descriptor.access_level`. The schedule is not described
  yet, so no program is announced; it will carry `user` the day it is. Levels are advisory
  (`bridge.access_levels`): the bridge does not enforce them.
- **Room keys** (decided on 2026-12-02): a room's device id and its key in `bridge/rooms_by_id` are
  `room-<group_id>`, so that no JSON Pointer token reads like an array index. `bridge/rooms` (the
  array) is unchanged.
- **Still to confirm**: the channel itself — a retained `bridge/descriptor` rather than
  Zigbee2MQTT-style `exposes` in `bridge/devices`.

## Head schedule audit (`bridge/head_schedules`, read-only)

Opt-in (`head_schedule_audit`, off by default; `head_schedule_interval`, 900 s, never under 60 s).
The bridge reads **one head per period**, in turn, through the local tunnel: the standard
attributes and the seven days of its weekly schedule, eight read frames, the link opened and
closed for that head. In the same step it reads the cloud schedule of the same target (the room
for a grouped head, the head itself for an isolated one). It publishes the retained topic
`bridge/head_schedules`, the last entry per head; a failed read gives `status: "unreadable"`.
Nothing is written. It needs the `local` extra (tinytuya); without it the audit logs one warning
and publishes nothing. The comparison (`head_schedule.compare_entry`) runs in the Home Assistant
Companion, which raises the repairs. Payload and rules: `docs/companion-contract.md` §3 in
`aghulas/ha-danfoss-ally`.

## Firmware tracking (`bridge/gateways`, `bridge/event`, read-only)

On by default (`firmware_interval`, 43200 s = 12 h, never under 3600 s; `0` turns it off). One
pass reads each **gateway** three times (module versions, update check, sub-device list), never one
request per head; the message center is read every 30 min for firmware messages only, and a new
one wakes the read of its gateway. Nothing can trigger or schedule an update: no `read.*`, no
`remove`, no setting changed. The last versions are kept in the state directory
(`firmware.json`, `0600`); the first start only seeds them. It publishes the retained
`bridge/gateways` **on change only**, a non-retained `bridge/event` `firmware_changed` for each
real version change, and the heads' ZigBee `software_build_id` in `bridge/devices`. Payloads:
`docs/companion-contract.md` §2.1 and §3 in `aghulas/ha-danfoss-ally`.

## Room coordinator (`danfoss-room-coordinator`)

A standalone, read-only aggregator for heads on a Zigbee2MQTT coordinator with no Danfoss gateway
and no cloud. It keeps its own room store, publishes `bridge/rooms` and `bridge/heat_demand` under
its **own** prefix, and answers `bridge/request/room/*` (`docs/z2m-cloud-parity.md` §6).

Its retained views are published **on change** only, and Zigbee2MQTT state traffic is flushed at
most once per tick (`tick_interval_s`, 15 s); a broker reconnection resends everything. Requests are
idempotent: send a unique `transaction` with each one; a redelivered request is answered again
without being applied twice.

```bash
danfoss-room-coordinator --source-prefix zigbee2mqtt --base-topic danfoss-rooms --store-path rooms.json
```

### Boiler relay shadow mode (`bridge/relay_shadow`, read only)

The coordinator reads the cloud boiler relays, their linked rooms and their heads from
`danfoss2mqtt` (`--relay-shadow-source`, read only). For each relay, it computes the ON/OFF decision it
*would* take and compares it with the relay's reported state. Over the window, it measures the
agreement and the ON time each variant rule (`min_rooms_2`, `hysteresis`) would save. It publishes
the result, retained, on `<base>/bridge/relay_shadow`. It **writes nothing**: there is no relay
command, no `/set` and no request topic. It adds no cloud or tunnel traffic, so it is on by default
(`--no-relay-shadow` turns it off). `danfoss2mqtt` now publishes each head's Tuya room as
`danfoss.room_id` on `bridge/devices`, so that isolated heads are counted. Contract:
[`docs/relay-shadow.md`](docs/relay-shadow.md).

### Write stages 2–7 (closed by default)

Every write stage is **closed by default**:

- **Room allowlist (`armed_rooms`, empty by default)**: no head receives any `/set` unless its
  `room_id` is listed (`--armed-room <room_id>`, `DANFOSS_ARMED_ROOMS`, or `options.json`).
  Requests targeting an unarmed room (`room/set-setpoint`, `room/set-schedule`, `room/set-mode`,
  `room/set-comfort-setback`, `room/restore-schedule`, `room/set-settings`) are refused with
  `status: "closed"`.
- **Per-stage opt-in flags (all `False` by default)**:
  - `--feed-external-sensor` (`DANFOSS_FEED_EXTERNAL_SENSOR`): Stage 3 event-driven room sensor
    feed (both `radiator_covered` modes, 30-min silence -> `-8000`).
  - `--mode-change-keeps-schedule` (`DANFOSS_MODE_CHANGE_KEEPS_SCHEDULE`): Stage 4 flag once a
    real-hardware trial confirms `programming_operation_mode=setpoint` keeps the ZCL schedule
    (when `False`, returning to `schedule` rewrites all 7 days).
  - `--reconcile-drift` (`DANFOSS_RECONCILE_DRIFT`): Stage 5 hourly drift reconciliation (capped at
    3 consecutive attempts, then flagged `reconcile_blocked`).
  - `--feed-load-mean` (`DANFOSS_FEED_LOAD_MEAN`): Stage 6 multi-head `load_room_mean` (coalesced
    with the sensor feed into one `/set` per head, `-8000` on clean stop). As Danfoss's feature
    catalogue asks, the mean leaves out offline heads, estimates below -500 and those older than
    90 min; at least two usable estimates are needed.
  - `--enable-holidays` (`DANFOSS_ENABLE_HOLIDAYS`): Stage 7 holiday edge automation (reconciled
    at startup and on ticks; publishes `bridge/holidays`). Each start and end is repeated until every
    head is read back, see [`docs/holiday-transitions.md`](docs/holiday-transitions.md).
  - `--enable-holds` (`DANFOSS_ENABLE_HOLDS`): accepts `room/hold`, one setpoint for one room until a
    given time, then a return to the schedule repeated until every head is read back.
    `--hold-max-duration-s` (`DANFOSS_HOLD_MAX_DURATION_S`, 12 h) caps it. See
    [`docs/room-hold.md`](docs/room-hold.md). Not tried on a real head yet.
  - `--propagate-window-open` (`DANFOSS_PROPAGATE_WINDOW_OPEN`): Stage 7 cross-room
    `window_open_external` propagation with max-duration cap. A head in covered-radiator mode may
    ignore it: the log warns, and `bridge/rooms` lists such heads in `window_blind_heads` (with or
    without this option, as their own window detection is disabled too).
    Each head told "open" is followed until it is read back clear, across lost messages, offline
    heads and restarts. A head that already reports `external_open` when the window opens is left to
    whatever set it. Not tried on a real head yet.
  - `--detect-schedule-loss` (`DANFOSS_DETECT_SCHEDULE_LOSS`): reads (`/get`, never `/set`) a head
    that may have restarted and publishes the heads without a schedule on `bridge/schedule_watch`.
    See [`docs/schedule-watch.md`](docs/schedule-watch.md). A real loss has not been tried yet.
  - `--verify-schedule-writes` (`DANFOSS_VERIFY_SCHEDULE_WRITES`): after a schedule write, reads the
    seven days back from each head and publishes `verified`, `different` or `unknown` on the same
    topic. Reads only, repairs nothing. Not tried after a real write yet.
  - `--schedule-day-writes` (`DANFOSS_SCHEDULE_DAY_WRITES`): writes `schedule_<day>` instead of
    `weekly_schedule` to the heads that expose it (Zigbee2MQTT 2.14.4 or later), so that a day sent
    to a sleeping head is kept for its next wake-up. Not tried on a real head yet.

Arm a room only for a supervised real-hardware trial, by its `room_id`:

```bash
danfoss-room-coordinator --armed-room room-abcd1234   # repeatable
# or options.json: {"armed_rooms": ["room-abcd1234"]}
# or env:          DANFOSS_ARMED_ROOMS=room-abcd1234
```

A user change writes `occupied_heating_setpoint`; a coordinator-initiated change writes
`occupied_heating_setpoint_scheduled`. Each head is reported `applied` / `mismatch` / `unreachable`.

## Security

No credentials or `device_id` are ever committed to this repository. `sign_key` and `ch_key` are not personal: they are the Danfoss app's own, the same for every install, and are built in (`install_material.py`); type them only if Danfoss changes them. When `device_id` is omitted, `danfoss2mqtt` generates and persists its own dedicated 44-hex `device_id` locally (`0600`).

## License

MIT — see [`LICENSE`](LICENSE).
