# Danfoss Ally Cloud Protocol (Path 1a)

Reference for the Tuya mobile app HTTP API (path 1a) and local Zigbee tunnel behaviour, distilled
from real-hardware trials (Nov–Dec 2026). Full historical traces are archived in
[`ha-danfoss-ally/docs/archive/interface-contract.md`](https://github.com/aghulas/ha-danfoss-ally/blob/main/docs/archive/interface-contract.md).

## 1. Identifiers

| Concept | Cloud Representation | Identifier |
|---|---|---|
| Home | Account home | `gid` (integer) |
| Gateway | `category: wg2` | `devId` |
| Room | Schedule-group (type 5) | `group_id` (integer), `pid` |
| Head | `category: wk` | `devId`, `meshId` = gateway, `nodeId` = Zigbee addr |
| Isolated head | Head with no schedule-group | `devId` (`resType: 1`) |

## 2. Hardware Rules (R1–R7)

- **R1 — Max 6 transitions/day per head**: each slot counts its start (unless `00:00`) and its end
  (unless another slot starts at that time); if no slot starts at `00:00`, the head adds a setback
  transition at `00:00` if room remains. Beyond 6 transitions, the cloud accepts the schedule but
  the head silently drops the day.
- **R2 — Writing one day pushes the whole week** to grouped heads using current comfort/setback.
- **R3 — Schedules carry their own setpoints**: after changing a room's comfort or setback
  setpoint, the room schedule must be rewritten (1 day suffices, R2) or heads revert at the next
  transition. *(Exception: isolated heads written via Cloud MQTT DP 118+16 / 119 update their own
  schedule transitions automatically.)* Room DPs: comfort `118`, setback `109` + `119` (sent
  together). Publishing the setback applies it **at once** as the heads' current setpoint, even in a
  comfort slot; the schedule rewrite restores the slot's setpoint 1 to 3 min later, so never skip it.
- **R4 — Manual mode (`DP 2 = manual`) erases the head's schedule**: returning to schedule requires
  rewriting the schedule, then publishing `at_home`.
- **R5 — `at_home`, `leaving_home`, `holiday` via DP 2 are cloud labels only**: they do not change
  the head's active setpoint on their own.
- **R6 — True operating mode is `DP 172`** (`operation_mode`, mirror of ZCL `0x0025`): bit 0 =
  schedule active, bit 1 = preheat, `0` = manual.
- **R7 — Propagation delays**: schedule/setpoint/manual writes reach heads in < 5 min on lightly
  loaded gateways; room settings take 5–10 min.

## 3. Core Cloud HTTP Routes

- **Homes & devices**: `tuya.m.location.list`, `tuya.m.my.group.device.list` (bulk snapshot, lags
  minutes after changes; per-device route is fresher). `update_time` is an event-driven registration
  timestamp — **never** infer measurement freshness from it; `online` is authoritative.
- **Rooms**: `m.life.my.group.device.group.list`, `m.life.my.group.device.relation.list`,
  `m.life.my.group.device.sort.list` (app room of each device/sensor), `m.life.group.room.map.get`.
  Room writes go through `s.m.dev.group.dp.publish` (`{dps, groupId}`, `groupId` = the room's
  `group_id`).
- **Schedules**: `tuya.m.custom.wkf.week.timer.list` (read); to write one day,
  `tuya.m.custom.wkf.week.timer.delete` then `tuya.m.custom.wkf.week.timer.create` (v1.0, `loops` =
  single-day mask, Sunday first; an empty day is `delete` only). Room: `resId` = `group_id`,
  `resType: 2`; isolated head: `resType: 1`, `gwId` = its `meshId`.
- **Holidays** (`tuya.m.solution.wkf.vacation.*`): `detail` (read: holiday in progress or planned,
  see `isRunning`); `plan.leave` and `cancel` validated on real hardware (`cancel` is for a planned
  holiday and clears the whole **home**, not one room); `plan.athome` and `leave.now` (end a running
  holiday) **not validated**.
- **Message center (read-only)**: `smartlife.m.msg.list` v2.0 (30-day retention, never call
  `read.*` or `remove`). `time` is epoch seconds (UTC); `dateTime` is the same instant as wall
  time in UTC, not the account's local time (use `time`).
- **Firmware tracking (read-only)**: `m.thing.firmware.upgrade.info.get` and
  `smartlife.m.device.sub.list` (3 reads per gateway; never triggers updates).
- **Unbind (destructive)**: `smartlife.m.device.reset` v3.0 removes the head from its gateway and the
  account. `resetFactory=false` keeps its identity (same `devId` once re-added to the same gateway);
  `true` = factory reset, **irreversible**: new `devId`, name and identity lost. In both cases
  re-pairing is not possible through path 1a and needs someone on site.

## 4. Install Material & Session Coexistence

The Tuya mobile API requires `sign_key`, `chKey`, and `deviceId` (`install_material.py`).
`sign_key` and `chKey` are app-wide constants built into `pydanfoss-cloud`; `deviceId` is
client-generated. Because Tuya keys sessions on `deviceId`, `danfoss2mqtt` generates and persists
its own dedicated 44-hex `device_id` (`0600`) so it coexists with the mobile app and
`danfoss-ally-mcp` without logging them out.
