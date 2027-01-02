# pydanfoss-cloud

Access library for the **unofficial Danfoss Ally cloud API** (path 1a, the mobile app's one — with
no developer app and no shared quota), extracted from the Home Assistant integration
[`danfoss_ally_cloud`](https://github.com/aghulas/ha-danfoss-ally). **No Home Assistant dependency.**

It provides:

- `CloudClient` — email/password login (+ installation secrets), list of heads, guarded writes
  (`tuya.m.custom.wkf.settings.change`, with the head's gateway as `gw_id`), room writes, schedules,
  holidays, rooms, robust re-authentication, optional distinct `deviceId`
  (`derive_distinct_device_id`) so a client does not share its Tuya session with the app.
- `decode` / `DanfossDevice` — decoding of the Tuya `dps` into a normalised model (product schema
  `03wvrwpv`), decoding of the E1–E15 fault codes.
- `writes` — value validation before sending and a per-model guard-rail.
- `keys` — fetching the gateways' `localKey` + LAN IP from the cloud.
- `local/` — local Zigbee tunnel (DP 198→199, tinytuya): attribute read/write (preheat 0x0025),
  weekly schedule.
- `mqtt_publish` — Tuya cloud MQTT codec, **no network**: protocol-2.3 frames (AES-GCM with the
  gateway localKey), topics, DP-publish payload, broker credential derivation.
- `mqtt_client` — `CloudMqttLink`, the live link built on that codec (paho-mqtt, extra `mqtt`):
  inbound report decoding, DP publish, confirmation by the gateway's echo. One connection per Tuya
  session; the write path carries the DPs proven on real hardware only (`writes.MQTT_WRITE_DPS`).
- `bridge_daemon` — standalone `danfoss2mqtt` bridge (CLI `danfoss2mqtt`): publishes the gateway
  fleet and native rooms in the Zigbee2MQTT dialect on Mosquitto.
- `firmware` — the bridge's read-only firmware tracking: per gateway, the Main/ZigBee module
  versions, a pending update and every sub-device's ZigBee version (three reads per gateway, never
  one per head), the last versions kept in the state directory, and the message center's firmware
  messages to date a change. Published as `bridge/gateways`, `software_build_id` in
  `bridge/devices` and a `firmware_changed` `bridge/event` (option `firmware_interval`, 12 h,
  0 = off). Contract: `docs/architecture/companion-contract.md` §3 in `ha-danfoss-ally`.
- `room_store` / `room_view` / `room_coordinator` — **read-only room coordinator** (CLI
  `danfoss-room-coordinator`), a sibling of `danfoss2mqtt` for heads on a Zigbee2MQTT coordinator
  with no gateway/cloud. It keeps its own room store, aggregates what the heads **report** into
  `<base>/bridge/rooms` and `<base>/bridge/heat_demand` under its own prefix, and answers
  `bridge/request/room/*` (store only). Stage 1 writes **nothing** to a head; setpoint fan-out,
  sensor feed and schedule are later, trial-gated stages (`docs/z2m-parity.md`).

Wire format and derivations: `docs/cloud-mqtt-channel.md` in the repository.

## Packaging

**Single** source: this folder (`custom_components/danfoss_ally_cloud/api/`). It is packaged under
the name `pydanfoss_cloud` by the repo's `pyproject.toml`, **without moving files**:

- the Home Assistant integration "vendors" this code (relative import `from .api import …`), which
  keeps the HACS install self-contained;
- other clients (the MCP connector `danfoss-ally-mcp`) depend on the PyPI release.

```
pip install pydanfoss-cloud            # core: client, decode, writes, keys, MQTT codec
pip install 'pydanfoss-cloud[local]'   # + tinytuya for the local Zigbee tunnel
pip install 'pydanfoss-cloud[mqtt]'    # + paho-mqtt for the live cloud-MQTT link
pip install -e '.[local,mqtt]'         # development install from the repository
```

## Dependencies

`pycryptodome`, `requests` (core); `tinytuya` (extra `local`, Zigbee tunnel); `paho-mqtt` 1.6.1 or
2.x (extra `mqtt`, imported only when a connection is opened). Python ≥ 3.11.

## Changes

- **0.26.1** — `mqtt_transport`, `room_coordinator_cli` (new modules): code moved, no change in what is read or
  written. The MQTT connection leaves `bridge_daemon`, the command line of the coordinator leaves
  `room_coordinator`; the names of the public API are still importable from their former modules.
  - Logs: the messages of the broker connection now come from `pydanfoss_cloud.mqtt_transport`, those of the
    coordinator's start from `pydanfoss_cloud.room_coordinator_cli`. Same texts, same levels: only a filter on
    the logger name needs a change.
  - Tests that patch `run_coordinator`, `load_coordinator_config` or `RoomStore` on `room_coordinator` to act on
    its start must now patch `room_coordinator_cli`.
- **0.26.0** — `bridge_daemon`, `bridge_health`, `client`, `z2m_contract`, `rooms`, `install_material` (new):
  preheating shown, calmer outages, no more keys to type.
  - Preheating: `danfoss2mqtt` publishes `preheat_status` on a head (DP 123, only when known) and
    `preheating` on each room of `bridge/rooms` and `bridge/rooms_by_id`: true when one online head both
    heats and preheats. `decode_z2m_state` reads `preheat_status` into `DanfossDevice.preheating` for the
    heads of `danfoss2mqtt` only (`from_cloud_bridge`): Zigbee2MQTT configures no report for it.
  - Login: `REQUEST_TOO_FREQUENTLY` and server errors (5xx codes included) raise `CloudError`, no longer
    `CloudAuthError`, so they do not ask for a new password. Any other code still raises `CloudAuthError`.
    Only `REQUEST_TOO_FREQUENTLY` was ever seen; the names of the server errors are assumed.
  - Failed logins are spaced in `danfoss2mqtt`: 60 s, then twice as long each time, 15 minutes at most, for
    the polls, the refresh requests and the commands alike. Polls go on meanwhile without a login, and count
    as failures. After a long refusal or outage at login, the bridge may thus need up to 15 minutes plus one
    `poll_interval` to come back: the next login goes with the first poll after the wait. For other users
    of `CloudClient` this is off (`space_logins`).
  - Requests that find the same session expired at the same time now share one login, for every user of
    `CloudClient`: each made its own before. An explicit `async_login()` still always logs in.
  - `bridge/cloud` gains `reason`, at the top level: null when the last poll worked, else `cloud`,
    `network` or `login_refused`. An unexpected error gives `cloud`.
  - Logs: one warning line at the first cloud or network failure of a series, one line when reads work
    again. An unexpected error keeps its traceback, once per series. Rooms or holidays alone refused are
    said once too, without traceback.
  - An outage at start no longer uses up the two new reads of an incomplete first list.
  - `sign_key` and `ch_key` may be left empty: they are the same for every install of the app and are now
    derived. A typed value still wins, each on its own. An account without keys, ignored until now, starts
    the bridge.
  Synthetic tests only: none of this was tried on a real account or a real head, a full login with the
  derived keys included.
- **0.26.0**, rooms — `room_control` / `room_coordinator` / `room_store`: with `propagate_window_open`, a head told
  that a window is open is followed until it is read back clear. The order to clear was sent once: a head
  that was offline, that lost the message, or whose window closed while the coordinator was stopped kept
  `external_open`. No new option.
  - An order not confirmed is sent again after 5 min, 15 min, then every hour, and when the head comes back
    online (never twice within 5 min). "Open" is not repeated once the head has shown it,
    restarts included, nor to a head in covered-radiator mode, which may never show it.
  - The heads driven are kept in the room store (`windows`) before they are written, and taken over after a
    restart. The 30 min cap counts from the opening, restarts included. After a restart, a head that saw the
    window and has not reported yet counts as open, until the cap or until it leaves Zigbee2MQTT. Past the
    cap it no longer holds the room: another head can start a new opening, the silent one cannot until it has
    closed.
  - A head that already reports `external_open`, and that the coordinator did not drive, is no longer written:
    it was cleared at the end of the opening, which undid the user's own automation.
  - `max_writes_per_tick` delays these writes and no longer loses any; they go before the other writes of
    the tick.
  - With a full disk, no head is told "open"; clearing goes on. The error is logged once for each room, until
    a save succeeds.
  - Unchanged: a room disarmed, or the option turned off, gets no clean-up write. Its heads are then
    forgotten, and so is a head taken out of the room. A head left in `external_open` by an older version is
    not known either: clear it by hand. An older version drops the record.
  - Limit: an automation that sets a head which has not reported its window yet (just after a restart), or a
    head already driven, cannot be told apart: that head is cleared at the end of the opening.
  - Limit: a head that never showed `external_open` is taken as clear at its first window report a minute or
    more after the order, which may only be the state Zigbee2MQTT remembers.
  Synthetic tests only: not tried on a real head yet.
- **0.25.0** — `icon_cloud` (new), `decode`, `client`, `bridge_daemon`: Danfoss Icon floor heating
  behind a **Danfoss gateway**, **read only**. Its room thermostat could pass for a radiator head,
  with settings read wrong: DP 116 is a head's window detection and an Icon's highest floor
  temperature. Both Icon products are now known by their product id.
  - `CloudClient` refuses the weekly schedule, the setpoint and the settings of an Icon, room or
    thermostat. When the cloud gives no product for a room, its devices are read first. Holidays
    are **not** blocked: leave the Icon rooms out of `room_ids` to keep them unchanged.
  - `danfoss2mqtt` publishes each thermostat as model `Icon`: room and floor temperature, setpoint,
    output, battery. `/set` does nothing. Icon rooms are left out of `bridge/rooms`.
  - The setpoint is given only when DP 16 and the current mode's own setpoint agree, the output only
    when the thermostat says whether it heats or cools.
  - **Not tried on real hardware**: no Icon at hand. The product ids and the meaning of the DPs come
    from the notes of one owner, Virki (<https://github.com/Virki-Workspace/danfoss-ally-is-tuya>).
    The newer Icon2 thermostat may have another product id, and is not covered.
- **0.24.2** — `room_coordinator` / `room_hold` / `room_store`: when a room already put back on its schedule
  by a request leaves a holiday (end, cancellation, edit), its heads are checked, with a read (`/get`), and
  those not on their schedule get it and are followed. In 0.24.1 nothing was done for such a room: a head
  that had missed the request (sent once when the room had already left the holiday, or sent by an older
  version) kept its setpoint, with no `transition` shown, unless `reconcile_drift` was on. Heads on their
  schedule are still not written. A `set-setpoint` asked during the holiday no longer outlives it in such a
  room. No new option. Synthetic tests only: not tried on a real head yet.
- **0.24.1** — `room_coordinator` / `room_hold` / `room_store`: the start and the end of a holiday are
  repeated until every head is read back, across restarts, broker outages and offline heads
  (`docs/holiday-transitions.md`). They were sent once: a head that missed the end stayed at the holiday
  setpoint unless `reconcile_drift` was on. Cancelling or editing a holiday, and a mode or a schedule asked
  during one, are followed the same way. No new option.
  - `bridge/rooms` shows `transition` while heads still owe a change (`heads_owed`, `overdue`, `blocked`).
  - At most four heads are written per pass, so a large site takes a few passes at each edge.
  - With a full disk, a holiday start waits and a holiday, mode or schedule request is refused; an end is
    still applied.
  - Before going back to an older version, wait until no room carries `transition`.
  Synthetic tests only: not tried on a real head yet.
- **0.24.0** — `cloud_dp199` / `bridge_daemon` / `decode`: live temperature, and no
  heating shown on a `Heat` nothing confirms. No request is added to the account.
  - Pushed readings, with `cloud_mqtt_listen` on: the temperature of a head (DP 169, hundredths) and the
    temperature, humidity and battery of a room sensor (DP 1, 2, 4). They win over the list for 15
    minutes, then a different value in the list replaces them, as for the raw frame. The room's
    temperature follows at the next poll.
  - `DanfossDevice.heating` is false when the cloud says `Heat` (DP 3) for a head in covered-radiator mode
    with no external temperature and no preheat, while the valve is at 0 %, the head asks for no heat and
    the room is at least 3 °C above the setpoint. Seen on real hardware on 2026-12-30. Any missing value
    leaves the cloud's answer.
  - `radiator_covered` is read from the device list (DP 159) and published.
  - Room coordinator: `room/hold` and `room/release-hold`, one setpoint for one room until a given time
    (`docs/room-hold.md`). Closed unless `enable_holds` is on. Not tried on a real head yet.
  Compared with the recorded heating of one site (December 2026, 3,078 room-hours shown as heating): a wider rule,
  asking neither covered mode nor the absence of a sensor or of a preheat, hides 45 minutes, 20 of them the false
  `Heat` above and the rest one 5-minute step in five rooms. The live temperature has synthetic tests only.
- **0.23.0** — `bridge_health` (new), `bridge_daemon`, `cloud_dp199`: the bridge when its
  reads go wrong or come late. The number of polls does not change.
  - Cloud outage: a device neither read nor heard for 30 minutes (`STALE_AFTER_S`, three polls if
    longer) is published `offline`; a head that still reports on cloud MQTT stays `online`.
    `bridge/state` says `online` only after a first read. New retained topic `bridge/cloud`: state of
    the reads and of the push link, times and counts, no identifier.
  - Incomplete device list: the devices of a home that gave no list are kept as last read, with their
    rooms and links, instead of leaving `bridge/devices`. A home that lists nothing loses its devices
    after three reads.
  - Cloud-MQTT link: tried again, further and further apart, when it could not be opened at start,
    was refused, or does not know a head's gateway. It used to be given up until a restart.
  - Setpoint command: the heads of the room are read again one by one (per-device route, at 10, 60, 120
    and 180 s, until they show it). Only a value read back is published.
  - Pushed mode (DP 2) and active setpoint (DP 171) are used, with the 15-minute limit of the other
    pushed values. `bridge/rooms` follows the heads' pushed state instead of the list alone.
  - `bridge/state` is sent again after a broker reconnection.
  Synthetic tests and simulations only: not run on a live installation yet.
- **0.22.1** — `cloud_dp199` / `bridge_daemon`: the values read from a pushed raw frame (DP 199)
  no longer hide the device list for good. The temperature, the setpoint and its bounds, the battery
  and the window detection of a device win over the list for 15 minutes (`PUSHED_DP_TTL_S`); then a
  different value in the list replaces them. Before, they stayed until the next push: with the
  cloud-MQTT link down, a head could show an old temperature or setpoint without end. A difference
  of rounding only is ignored, so the temperature keeps its hundredths. The operation mode, the
  faults and the attributes the list does not return are unchanged.
- **0.22.0** — `cloud_dp199` / `bridge_daemon`: heating state without the device list's delay.
  With `cloud_mqtt_listen` on, the bridge also reads the three heating DPs a head pushes already
  decoded: DP 3 (`running_state`), DP 162 (`heat_required`) and DP 170 (`pi_heating_demand`). A
  pushed value is published at once and wins over the list for 15 minutes (`PUSHED_DP_TTL_S`), as
  the list returns it minutes late; then the list wins again, so that a lost push cannot leave an
  old value for good. No request is added to the account. `bridge/rooms` still follows the list.
- **0.21.0** — `room_view` / `room_coordinator`: heads that may not react to an open window.
  Each room of `bridge/rooms` gains `window_blind_heads`, the members reporting `radiator_covered`
  true (empty list otherwise), whatever `propagate_window_open` says: Danfoss disables the head's
  own window detection in covered-radiator mode. When an open window is propagated to such a head,
  the order is still sent and the log warns that the head may ignore it. That a covered head
  ignores `window_open_external` comes from another project's trial, not from our hardware.
- **0.20.0** — `icon`: Danfoss Icon and Icon2 floor heating received through Zigbee2MQTT, **read
  only**. `decode_icon_descriptor` and `decode_icon_state` give an `IconDevice` and one `IconRoom` per
  room that exists: temperature, setpoint, output (`action`: heating, cooling, idle), battery, floor
  temperature, humidity and fault. Invalid values (-327.68 without a floor sensor) are left out, and
  `reachable` is false for a thermostat the controller lost, whose last readings Zigbee2MQTT repeats.
  Separate from `DanfossDevice`: `decode_z2m_descriptor` still answers `None` for them, so rooms,
  relays and heat demand never see them, and no command can be built. No Icon at hand: written from
  Danfoss's Zigbee API document, Zigbee2MQTT's code and messages published by owners.
- **0.19.2** — `z2m_contract`: only known Danfoss models are classified. Any other device naming
  Danfoss as its vendor was guessed from its description: Icon and the Zigbee repeater passed for
  writable heads, Icon2 for a room sensor. They are now ignored, like a device of another brand. An
  Ally head without its Zigbee2MQTT definition is still known by its Zigbee model id
  (`HEAD_ZIGBEE_MODELS`). No Icon, Icon2 or repeater at hand: synthetic tests only.
- **0.19.1** — `room_coordinator`: four fixes of the schedule watch; nothing changes with its options
  off, the default. A head at fault is cleared by seven good answers only. A room is not read while a
  schedule is being written to it, which could show a head as `different` by mistake. Heads that left
  the network while the coordinator was stopped are dropped from the saved view, and a broker that
  comes up late no longer has that view replaced by an empty one. Synthetic tests only.
- **0.19.0** — `room_coordinator`: three options, all **off by default**; without them nothing changes.
  `--detect-schedule-loss` reads a head that may have restarted and tells when its weekly schedule is
  gone. `--verify-schedule-writes` reads the seven days back after a schedule write. Both only read
  the heads and repair nothing; the result is on `bridge/schedule_watch`. `--schedule-day-writes`
  writes `schedule_<day>` instead of `weekly_schedule` where the head exposes it. The read was proven
  on one real head; a real loss, the check after a real write and the day-by-day write were not tried.
  See `docs/schedule-watch.md`.
- **0.18.1** — `room_coordinator`: `load_room_mean` follows Danfoss's rules for unusable estimates.
  Those below -500 (only -8000 was) and those of a head silent for more than 90 minutes are left out,
  and an offline head no longer stops the balancing of its whole room. At least two usable estimates
  are still needed, and a head with load balancing off still keeps its room unbalanced. Only with
  `--feed-load-mean`, off by default.
- **0.18.0** — `z2m_contract` / `decode`: Ally heads sold as Popp (`701721`) and Hive
  (`UK7004240`), by Zigbee2MQTT definition model, are decoded as heads, with
  `DanfossDevice.vendor`, `.white_label` (its `max_setpoint`: 35 / 32 °C) and `.read_only`. No
  write is verified on them, so `room_coordinator`, `relay_z2m` and `relay_shadow` leave them out,
  as before. A Hive head without its Zigbee2MQTT definition (unfinished interview) names Danfoss as
  its maker and passed for a writable Danfoss head: its Zigbee model now makes it read only too.
- **0.17.2** — `head_schedule`: in the last 7 days of a holiday, only what falls between the head's
  read and the holiday's end is judged. The gateway already holds the normal week for the days after
  it, and a head that kept the holiday was reported as `holiday_not_applied` (or `differs` when the
  cloud does not label it as on holiday). A head read after the end while the record still says
  active is `unknown`. Whole week judged when the end is unknown or a week or more away, as before.
- **0.17.1** — `room_coordinator`: a running holiday can be edited (`holiday/set` with its
  `holiday_id`). A new temperature is sent once to the rooms it holds; a room taken off the list, or
  a start moved to the future, sends the rooms back to their schedule (they stayed at the holiday
  temperature, a removed room even after the end). A room set by hand since is left as it is. An
  edit that must write to a room none of whose heads is reported yet is refused, nothing changed.
  Holidays that overlap on a room: leaving one (end, `holiday/cancel` or edit) puts the room on the
  other running one instead of its schedule, so one holiday can replace several without heating.
- **0.17.0** — `room_coordinator`, `room_store`, `room_view`: new request `room/set-home`, which
  records the home (building) of existing rooms: `room_ids` (or `room_id`), `home_id` (`null` clears
  it) and an optional `home_name`. All or nothing, and a label only: nothing is written to a head.
  `room/create` accepts `home_name` too. The name is stored with the room and published in
  `bridge/rooms` next to `home_id`, for a home the Danfoss account no longer names. Without a name in
  the request, a room staying in the same home keeps the one it had; a room changing home loses it.
- **0.16.1** — `z2m_contract`, `relay_shadow`, `relay_z2m`, `room_coordinator`: the demand a head
  leaves just after its valve adaptation no longer counts either. A head reports the end of the run
  one or two reports (57 to 121 s, measured) before it drops `heat_required`: each end of run
  therefore made its room call for heat for a minute or two. That tail is discounted for
  `ADAPTATION_TAIL_S` (240 s) after the last message that showed the run, while every message still
  proves that the room needs no heat (same proofs as `is_adaptation_only`, unchanged). A demand that
  stops, a setpoint raised or a missing proof ends the tail for good. `decode_z2m_state` takes an
  optional `now` (caller's monotonic clock); without it, behaviour is that of 0.16.0. A coordinator
  that starts or reconnects during a tail has not seen the run: that demand counts.
- **0.16.0** — `room_coordinator` / `room_store`: site template of room settings. Option
  `default_room_settings` (object, empty by default = unchanged behaviour; CLI
  `--default-room-settings JSON`, env `DANFOSS_DEFAULT_ROOM_SETTINGS`), keys of
  `write_job.ROOM_SETTING_KEYS` (`child_lock`, `window_detection`, `min_setpoint`,
  `max_setpoint`, `preheat`, `exercise_day`, `exercise_time`), validated by
  `validate_room_settings` at start: a bad value stops the coordinator with a clear message.
  `room/create` accepts `settings` (partial override) and `apply_defaults` (default `true`); the
  effective settings are validated before the room is created, stored in the room's `desired`,
  returned in the response and published in `bridge/rooms` (`desired`, `settings_pending`). No
  head is written at creation: the settings are sent **once**, by the `room/set-settings` job
  (per-head `job_status`, response on `bridge/response/room/apply-defaults`), at the first tick
  where the room is armed and every member is reported and online. Later drift is left to Stage 5
  reconciliation, which leaves the pending settings to that job and never writes `preheat` to a
  room without a schedule (it would start the head's factory one). A room that already exists is
  never changed by the template: send it `room/set-settings` (heads that already match get no
  write).
- **0.16.0** — `write_job` / `z2m_contract` / `room_view`: weekly valve exercise in the room
  settings. `exercise_day` (`monday` … `sunday`) and `exercise_time` (**text** `"HH:MM"`), accepted
  by `room/set-settings`, `room/create` and `default_room_settings`, written as `day_of_week` /
  `trigger_time`, read back, compared for drift and reconciled. Any other form is refused: a number
  makes Zigbee2MQTT write "undefined", which silently disables the exercise. During daylight saving
  time the exercise can be an hour off (the head keeps standard time). Zigbee2MQTT rooms only.
- **0.16.0** — `z2m_contract`, `relay_shadow`, `relay_z2m`, `room_view`: a head that runs its
  valve adaptation no longer counts as a heat demand of its own. `is_adaptation_only` discounts it
  only when one state message proves it: `adaptation_run_status` in progress, measured temperature
  at least 2 °C (plus a positive regulation offset) above the active setpoint, preheat not
  enabled (a head in `schedule_with_preheat` is never discounted), and a temperature that is the
  room's (radiator not covered, or an external measurement). In every other case, a missing value
  included, the demand counts as before. A discounted head is idle, not unknown (unknown ends in
  the relay's fail state, ON). New keys:
  `heads_adaptation_only` per room in `bridge/relays` and `bridge/relay_shadow`, and
  `rooms_discounted` (`group_id`, `name`, `heads`, `reason: "adaptation_run"`) in
  `bridge/heat_demand`. `max_valve` stays the measured opening.
- **0.15.2** — `room_coordinator` / `relay_z2m` / `z2m_contract`: the relay state retained on the
  broker is kept at startup, and `BRL01` (the Zigbee model id of the `014G2479`) is classified as a
  boiler relay, no longer as a head.
- **0.15.1** — `z2m_contract`: `014G2479` recognized as a boiler relay model.
- **0.15.0** — `room_coordinator` / `room_store`: arm and disarm a room **without
  restarting** the add-on. New requests `<base>/bridge/request/room/arm` and `room/disarm`,
  `{"room_id": ...}` or `{"room_ids": [...]}` (a batch is one request, all or nothing), with
  `transaction` deduplication. Closed by default: option `allow_runtime_arming` (CLI
  `--allow-runtime-arming`, env `DANFOSS_ALLOW_RUNTIME_ARMING`), `false` answers
  `status: "closed"` and ignores armings already persisted. Effective armed set =
  `armed_rooms` ∪ runtime armings; runtime armings are persisted in the room store
  (`armed_rooms` key) and survive a restart; `room/delete` drops them. An unknown room is
  refused; a room armed by the option cannot be disarmed by a request (change the option).
  `bridge/rooms` gains `armed` and `armed_source` (`option` | `runtime` | `null`). Disarming
  writes nothing to the heads (no clean-up: a held holiday setpoint, `window_open_external` or
  `load_room_mean` stays as it is) and every later `/set` to that room is dropped, including
  one from a job already running; a job waiting for a confirmation ends at once with
  `room disarmed during the job`. A room on a running holiday (in its `saved_modes`) cannot be
  disarmed: cancel the holiday or wait for its end. Holidays: a room armed while its holiday is
  already active joins it at the next tick; exit writes go only to rooms that entered the
  holiday. `bridge/holidays` gains `applied_rooms` (sorted `saved_modes` keys, to compare with
  `detail.rooms`); the `room/arm` reply lists `joins_active_holidays` (`{room_id: [holiday_id]}`,
  holiday setpoint sent at the next tick), and the start logs the armed rooms that join a running
  holiday at the first pass.
- **0.14.0** — `relay_z2m` (new), `relay_drive` (new), `room_coordinator`: boiler relay on
  Zigbee2MQTT (`docs/relay-zigbee2mqtt.md`). Option `relays_z2m` (list of `{"device": friendly
  name or IEEE, "rooms": [coordinator room_id], "state_key": "state", "drive": false}`) reads a relay
  Zigbee2MQTT has no definition for: identified by configuration only, state parsed tolerantly
  (`state`, a single `state_<ep>`, `relay_on`; anything else unknown), never aged (availability
  decides), heads from the store's rooms on the coordinator's prefix, `heat_required` stale after
  2 h (`relay_z2m_input_stale_s`). New retained `bridge/relays` (shadow decision per rule plus the
  `drive` rule, drive status, alarms). Drive stage **closed by default**: commands only with
  `relay_drive: true` **and** the relay's `"drive": true`; fail state ON after 30 min of unknown
  demand, minimal delay and hourly cap on switches away from it, `/get` read-back with one retry then
  alarm, keep-alive every 15 min and re-send on start, broker reconnection and Zigbee2MQTT back
  online, alarm on changes it did not command. Options `relay_drive_rule`, `relay_drive_fail_state`,
  `relay_drive_fail_delay_s`, `relay_drive_min_switch_interval_s`,
  `relay_drive_max_switches_per_hour`, `relay_drive_confirm_timeout_s`, `relay_drive_retries`,
  `relay_drive_keepalive_s`. The `danfoss2mqtt` shadow (`bridge/relay_shadow`) is unchanged.
- **0.13.0** — `firmware` (new) and `bridge_daemon`: read-only firmware tracking. Option
  `firmware_interval` (s, 43200 by default, floor 3600, `0` = off; CLI `--firmware-interval`, env
  `DANFOSS_FIRMWARE_INTERVAL`). Per gateway and per pass: `m.thing.firmware.upgrade.info.get`,
  `m.thing.device.product.check.for.updates` and `smartlife.m.device.sub.list` (three reads,
  never one per head); `smartlife.m.msg.list` every 30 min, firmware messages only, with a
  high-water mark. New retained `bridge/gateways` (published on change only), non-retained
  `bridge/event` `{"type": "firmware_changed", ...}` per real change, `software_build_id` and
  `date_code` in `bridge/devices` (`z2m_contract` encodes and decodes them; `DanfossDevice`
  gains `software_build_id`). State in `<state_dir>/firmware.json` (`0600`). A failing publish
  or save is logged and the task carries on.
- **0.12.1** — `room_coordinator`: publish on change. `bridge/rooms`, `bridge/holidays` and
  `bridge/heat_demand` are sent only when their serialized content changes (heat demand compared
  without `ts`, resent every third of `valid_for_s` so it never expires). Zigbee2MQTT state and
  availability messages no longer republish at once: the tick flushes them, at most once per
  `tick_interval_s`. Request responses still leave at once; `refresh` forces a full publication.
  After a broker reconnection (seen at the next tick) the coordinator resends `bridge/state`
  `online` and every view. Idempotent requests: a repeated `bridge/request/*` with the same
  `transaction` and payload (QoS 1 redelivery) is answered with the response already sent and
  never applied twice (window of 256 entries / 10 min); a `holiday/set` without `holiday_id`
  identical to an existing holiday returns that holiday (`"duplicate": true`) instead of creating
  another one. Fixes the incident of 21/12/2026 (Home Assistant's MQTT client dropped every 3–5
  minutes under ~95 republications a minute per topic).
- **0.4.2** — `z2m_contract`: decode real Zigbee2MQTT 2.x string enums (`thermostat_orientation`
  `horizontal`/`vertical`, `viewing_direction` `normal`/`flipped`, `keypad_lockout` `lock1`).
  `bridge_daemon`: auto-generate and persist a dedicated 44-hex `device_id` when omitted.
- **0.4.1** — `bridge_daemon`: route `occupied_heating_setpoint` on `/set` through the proven
  `CloudClient.async_set_room_setpoint` path (guarded by `WRITE_VERIFIED_PRODUCTS`), explicitly
  log unsupported non-cloud `/set` fields instead of silently dropping them, keep strong task
  references for in-flight writes, and re-poll only after an actual write.
- **0.4.0** — v2.x Bridge + Companion foundation (`docs/architecture/companion-contract.md` in `ha-danfoss-ally`):
  `z2m_contract` (bidirectional Zigbee2MQTT dialect encoder/decoder for Danfoss Ally heads,
  `014G2480` room sensors, and boiler relays) and `bridge_daemon` (`StandaloneDanfoss2MqttDaemon`,
  `PahoMqttTransport`, `BridgeConfig`, `async_run_bridge`, and the `danfoss2mqtt` CLI console
  script with `/data/options.json` support for the Home Assistant Add-on).
- **0.3.1** — additive, no change to existing behaviour. `writes`: `MQTT_CANDIDATE_DPS` (DPs
  implemented on the cloud-MQTT write path but not proven on real hardware), `mqtt_dp_open()`, and
  an optional third argument `supervised` to `mqtt_write_value()` (the candidates opened for a
  supervised trial; without it only the proven DPs pass, as before). `CloudClient`:
  `device_list_complete` and `device_list_homes` say whether the last `async_list_devices` had an
  answer from every home (the list itself is unchanged and still tolerant of a degraded home).
  `writes.MQTT_TENTHS_RANGE` and the setpoint bounds as candidates (DP 18 upper, DP 27 lower,
  DP 120 pause setpoint, tenths of °C within the product schema's range); `const.DP_LOWER_TEMP`.
  The isolated-head setpoints as candidates too: DP 118 (comfort) with its companion DP 16,
  DP 119 (setback). After their supervised writes on real hardware (2026-11-19), DP 116, 18, 27
  and 120 moved from `MQTT_CANDIDATE_DPS` to `MQTT_WRITE_DPS`: they pass `mqtt_write_value()`
  without `supervised`. DP 118, 16 and 119 followed after their own supervised writes
  (2026-11-19/20). Preheat (DP 1) as a candidate, the only one left, and
  `writes.MQTT_TUNNEL_CONFIRMED_DPS`: the DPs whose write the gateway's echo and the cloud read
  cannot confirm (DP 1), to be confirmed by a local-tunnel read of the head.
- **0.3.0** — `gw_id` on `async_write_setting` (the head's gateway; it defaulted to the head
  itself); distinct `deviceId` (`derive_distinct_device_id`, `CloudClient(distinct_device_id=…)`);
  `mqtt_publish` and `mqtt_client` (extra `mqtt`); holiday, room, relay and unbind calls; active
  setpoint and heating state in `decode`. No rename of the 0.2.0 public names.
- **0.2.0** — public API renamed to English; first PyPI release.

## Disclaimer

Undocumented API, obtained by observing the app's protocol: it can change or be cut off. Secrets
(session token, `localKey`, credentials): never logged or committed.
