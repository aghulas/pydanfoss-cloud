# Boiler relay on Zigbee2MQTT: shadow source and drive stage (`bridge/relays`)

Stages B (shadow, on the Zigbee2MQTT source) and C/E (drive) of the boiler relay design
(`ha-danfoss-ally`, `docs/relay-zigbee.md`, cited below as "design §n"). Written for the boiler relay
**Hc3** (Danfoss `014G2479`, building A circuit), which leaves its Danfoss gateway for Zigbee2MQTT
around 23/12/2026. Code: `src/pydanfoss_cloud/relay_z2m.py` (read side, no write path),
`src/pydanfoss_cloud/relay_drive.py` (drive decision, no transport), wired in `room_coordinator.py`
(`_tick_relays_z2m`, and `_publish_relay_command`, the only code that commands a relay).

**Closed by default.** A relay listed in `relays_z2m` is read only. It is commanded only when the
global switch `relay_drive` is on **and** the relay's own `"drive": true` is set. With one of the two
missing, no `/set` reaches any relay (tested).

The `danfoss2mqtt` shadow (`bridge/relay_shadow`, `docs/relay-shadow.md`) is unchanged and keeps
running for the relays still on a gateway.

## Installation premises (owner's answers, design §5.1, §8)

- The boiler input is wired on the relay's **NC** contact (terminal 4, COM–OFF).
- Relay **OFF**, or relay **without power**: the circuit's regulation is in **standby** (pump
  stopped, no heat requested). Frost protection stays active in standby; a long standby is harmless.
- Relay **ON**: the circuit runs on the boiler's own programme and regulation, which also manages
  its own cycle times.
- A manual way to put the circuit back in service exists in the boiler room.

Hence the **safe state is ON** (`fail_state`, design §5.2): the cost of ON is energy, the cost of
OFF is cold rooms.

## Reading a relay that Zigbee2MQTT does not know

Zigbee2MQTT has no definition for the `014G2479` (design §2.2). After the interview it will most
likely show an **automatically generated definition**: an on/off switch on cluster `0x0006`
(`genOnOff`) with a `state` property, perhaps `state_<endpoint>` [Z]. What it really exposes is
known only after the interview [H].

**Confirmed by the interview of 23/12/2026** (the text above was written before it):

- vendor `Danfoss`, model `BRL01`, mains-powered router, `genOnOff` on endpoint 1, no `0xEF00` and no
  manufacturer-specific cluster. Generated definition (`supported: false`), state on `state`; no
  external converter needed. The `BRL01` model classifies it as a relay; before that, the `Danfoss`
  vendor alone made it a **head**.
- **`power_on_behavior` is exposed but not supported**: the relay answers `UNSUPPORTED_ATTRIBUTE`. The
  generated definition lists it without knowing. After a mains cut, count on
  **OFF = standby** (expected, not measured: this relay has not been commanded ON yet).
- **State reporting cannot be configured**: `configReport` on `genOnOff` is refused
  (`UNSUP_COMMAND`). A change made at the relay (CH button, mains cut) may never be published.

**Consequence: `reported` is the last state known, not a proof of the present one.** A relay left ON
that loses mains is expected back OFF while the retained message, hence `reported`, may still say `ON`. Only a
read (`/get`) tells. An armed drive reads the relay after each command and keep-alive (15 min at
most); in **shadow mode nothing reads it**.

Rules applied:

| Point | Rule |
|---|---|
| Which device is the relay | The **configured** `device`: its Zigbee2MQTT friendly name or IEEE address. Vendor, model and description are ignored (never guessed from `_TZ3000_*` strings). The friendly name must not contain `/`. |
| Its state | `parse_relay_state`: the configured `state_key` (default `state`), `ON`/`OFF` in any case or a boolean; with `state` absent, **exactly one** `state_<ep>` key; then `relay_on`. `TOGGLE`, numbers, two endpoints, or nothing: **unknown**, never guessed. A message without a usable state learns nothing. |
| Freshness of the relay | A generic on/off device reports on change at best (this relay: no report configured, see above), so its last reported state **does not age** and may be out of date. It becomes unknown when Zigbee2MQTT's availability says `offline` (only if `availability` is enabled there), when Zigbee2MQTT itself goes `offline`, or after a broker reconnection (unless redelivered since). |
| After a coordinator restart | Zigbee2MQTT does not retain device states by default, and a relay that does not change does not report: in shadow mode (no `/get`) its state would stay **unknown**. Hence the device option `retain: true` on the relay only (procedure step 2.7, **answer 9**: yes). The retained state is kept whether it arrives before or after `bridge/devices`, and whether the broker accepts the first connection before or after the coordinator's start. It is the last state published, not a fresh reading. An armed drive reads it itself (`/get` after its first command). |
| Its rooms | **Coordinator rooms** (`room_id` of the store), listed in `rooms`. Only rooms on the coordinator's source prefix count. A listed room missing from the store is unknown, never idle. |
| A room's heads | The store's members, as Zigbee2MQTT lists them. A member Zigbee2MQTT does not list is an unknown head. A room with no member is idle. |
| A head's vote | Same rule as the cloud shadow: `heat_required` only (`pi_heating_demand` and `running_state` do not vote); offline heads do not vote. A demand proven to come from an adaptation run alone is idle (`docs/relay-shadow.md`, *Decision*). Stale after `relay_z2m_input_stale_s` (**2 h**, design §4.3). This relies on Zigbee2MQTT's `cache_state` (on by default), which repeats `heat_required` in every state message of the head. |

Rules evaluated: `baseline`, the `relay_shadow_variants` and the **`drive`** rule (last), which is the
one the drive stage follows.

## Drive guards

| Guard | Value (default) | Source |
|---|---|---|
| Wanted state | the `drive` rule: `min_rooms_calling` 1, `on_delay_s` 120, `off_delay_s` 900, `min_on_s` 600, `min_off_s` 300 | design §4.3 starting values, kept (**answer 2**; to adjust after observation) |
| Fail-safe | demand unknown for `fail_delay_s` **1800** → target `fail_state` **ON**; before that, the last commanded state is **held** (unknown is never "no demand") | design §4.3 step 3, §5.2, §5.4 alarm 7 |
| Minimal delay between two switches | `min_switch_interval_s` **300** | task; design §4.3 |
| Cap | `max_switches_per_hour` **4**; above it the relay stays in its state, alarm `rate_limited` | design §4.3, §5.4 alarm 5 |
| Direction | Both guards above hold back only a switch **away from** `fail_state` (ON → OFF). A switch towards ON is never delayed. Since every cycle needs one ON → OFF, the cap still bounds the cycles. Before the first command after a start, the relay's reported state is the reference and the start counts as the last switch: a coordinator restart never lets an OFF through sooner than the minimal delay. | **answer 1** (yes) |
| Read-back | after every command, `/get` of the state; the relay must report the commanded state in a message received **after** the command, within `confirm_timeout_s` **60**, else re-sent `retries` **1** time, then alarm `not_following` (≈ 2 min) | design §4.4, §5.4 alarm 2 |
| Keep-alive | the commanded state is re-sent every `keepalive_s` **900**, at the first evaluation, after a broker reconnection, and when Zigbee2MQTT comes back `online` | design §5.3 |
| Two writers | a reported change nobody commanded → alarm `external_change` (cleared by the next confirmed command, or after 1 h); the keep-alive restores the commanded state | design §5.4 alarm 8; **answer 4** (kept: restored within 15 min) |

Alarms in `drive.alarms`: `relay_unavailable` (not listed by Zigbee2MQTT, or `offline`, for
10 min; `offline` exists only with Zigbee2MQTT's `availability` enabled: **without it, a relay that
loses mains raises no such alarm**), `relay_state_unknown` (listed and online, but no state known
for 10 min: see `retain`),
`not_following`, `off_with_demand` (reported OFF while the baseline calls, 30 min),
`on_without_demand` (reported ON while no room calls, 2 h), `rate_limited`, `decision_unknown`
(fail state applied), `external_change`, `source_offline` (Zigbee2MQTT `offline`), `cannot_send`
(armed, but broker, Zigbee2MQTT or relay unreachable). The Companion does not read them yet:
relay entities in the `ha-danfoss-ally` Companion that read `bridge/relays` are a **precondition of
any real arming** (answer 7, procedure step 5; separate change).

### What software cannot do

- **Broker lost.** Without Mosquitto the coordinator can command nothing, and Zigbee2MQTT nothing
  either. The relay keeps its last state (accepted by the owner, design §8 answer 4, confirmed on
  21/12/2026, answer 8 below; to measure). On reconnection the coordinator treats every input older than its last
  tick as unknown until reported again (a retained message redelivered meanwhile is kept), re-sends
  the commanded state at once, and applies the fail state if the demand stays unknown
  for 30 min. The relay design's dead-man options (§5.2 a/b) are not pursued (owner, 2026-11-29).
- **Zigbee2MQTT down, or the relay unreachable.** Same: last state kept, alarm, re-send when back.
- **Relay without mains.** It falls to OFF = standby (design §5.2). Alarm
  `relay_unavailable` **only if** Zigbee2MQTT's `availability` is enabled; otherwise
  `reported` keeps the last state. Armed, the next keep-alive gets no answer and raises
  `not_following`; **unarmed, nothing shows it**. When mains returns the relay is expected to stay OFF
  (not measured); an armed drive sends its state again at the next keep-alive, an unarmed one never
  does.
- **Coordinator stopped.** It sends nothing on stop: the relay keeps its last state. `bridge/state`
  goes `offline` (last will).
- The coordinator never shows a relay state the relay did not report: `reported` is the relay's own,
  `commanded` (armed) or `would_command` (not armed) is labelled as such.

## Options

| Option (`options.json`) | Env | Default |
|---|---|---|
| `relays_z2m` | `DANFOSS_RELAYS_Z2M` (JSON) | `[]` (no relay) |
| `relay_z2m_input_stale_s` | `DANFOSS_RELAY_Z2M_INPUT_STALE_S` | 7200 |
| `relay_drive` | `DANFOSS_RELAY_DRIVE` | `false` (no CLI flag on purpose) |
| `relay_drive_rule` | `DANFOSS_RELAY_DRIVE_RULE` (JSON) | `{"min_rooms_calling": 1, "on_delay_s": 120, "off_delay_s": 900, "min_on_s": 600, "min_off_s": 300}` |
| `relay_drive_fail_state` | `DANFOSS_RELAY_DRIVE_FAIL_STATE` | `ON` |
| `relay_drive_fail_delay_s` | `DANFOSS_RELAY_DRIVE_FAIL_DELAY_S` | 1800 |
| `relay_drive_min_switch_interval_s` | `DANFOSS_RELAY_DRIVE_MIN_SWITCH_INTERVAL_S` | 300 |
| `relay_drive_max_switches_per_hour` | `DANFOSS_RELAY_DRIVE_MAX_SWITCHES_PER_HOUR` | 4 |
| `relay_drive_confirm_timeout_s` | `DANFOSS_RELAY_DRIVE_CONFIRM_TIMEOUT_S` | 60 |
| `relay_drive_retries` | `DANFOSS_RELAY_DRIVE_RETRIES` | 1 |
| `relay_drive_keepalive_s` | `DANFOSS_RELAY_DRIVE_KEEPALIVE_S` | 900 |

`relays_z2m` item: `{"device": "<friendly name or IEEE>", "rooms": ["<room_id>", ...],
"state_key": "state", "drive": false}`. `relays_z2m` needs `relay_shadow` on; `relay_drive: true`
with no relay marked `"drive": true` is refused at start.

The coordinator add-on's `config.yaml` schema must declare these options before they can be set
from Home Assistant (follow-up in the add-on repository, not in this package).

## Payload

`<base>/bridge/relays`, retained, JSON, republished on every change of a decision, a reported state or
the drive status, and at least every 60 s. Same shape as `bridge/relay_shadow` (one entry per
configured relay, keyed by its `device` string), plus:

```json
{
  "mode": "shadow",
  "writes": "none",
  "drive_enabled": false,
  "source": "zigbee2mqtt",
  "source_online": true,
  "input_stale_s": 7200.0,
  "rules": {"baseline": {}, "min_rooms_2": {}, "hysteresis": {}, "drive": {}},
  "relays_config": {"<device>": {"device": "<device>", "rooms": ["<room_id>"], "state_key": "state", "drive": false}},
  "relays": {
    "<device>": {
      "name": "<friendly name>",
      "reported": "OFF",
      "wanted": {"baseline": true, "min_rooms_2": false, "hysteresis": true, "drive": true},
      "unknown_reason": null,
      "rooms": [{"room_id": "<room_id>", "name": "<room>", "linked": true, "calling": true,
                 "resolved_by": "store", "heads": 2, "heads_calling": 1, "heads_unknown": 0, "heads_offline": 0,
                 "heads_adaptation_only": 0}],
      "stats": {},
      "variants": {},
      "drive": {
        "armed": false, "writes": "none",
        "wanted": "ON", "target": "ON", "reason": "demand",
        "would_command": "ON", "reported": "OFF",
        "pending": null, "last_result": null, "unknown_for_s": null,
        "switches_last_hour": 1, "alarms": ["off_with_demand"],
        "history": [{"ts": 1766500000, "state": "ON", "why": "would_switch"}],
        "settings": {"fail_state": "ON", "fail_delay_s": 1800.0, "min_switch_interval_s": 300.0,
                     "max_switches_per_hour": 4, "confirm_timeout_s": 60.0, "retries": 1, "keepalive_s": 900.0}
      }
    }
  }
}
```

When armed: `mode` and `writes` are `drive` / `relay`, and the drive status carries `commanded`
instead of `would_command`, plus `pending` (`target`, `attempts`, `age_s`) while a command awaits its
read-back. `reason` is one of `demand`, `hold_unknown`, `waiting` (nothing known yet, nothing ever
commanded), `fail_safe`, `anti_flap`, `rate_limited`. `history` keeps the last 10 commands
(`switch`, `resend`, `keepalive`, `retry`, or `would_switch` when not armed).

Under Zigbee2MQTT nothing drives the relay while the drive is off: the `agreement` statistics of the
shadow compare the rule with a relay that no longer moves, and **mean nothing**. The shadow period on
this source validates the inputs (rooms resolved, heads fresh), the decisions and the relay's
reporting, not an agreement.

## Procedure for Wednesday 23/12 (Rémi on site)

Nothing below is done by a Claude session: every step that touches the Pi, Zigbee2MQTT, the relay or
the boiler is Rémi's, with his go-ahead. Today the boiler room is stopped and the relay is
unpowered.

**Prerequisites (before the visit):** this package released and the coordinator add-on rebuilt with
it, its `config.yaml` declaring the options above (follow-up); `relay_drive` absent or `false`. One
driver of the live install for the day (no other session restarts Home Assistant or the add-ons).

### 1. Before touching the relay: record its links

1. Read `danfoss2mqtt/bridge/relays` (retained) and note Hc3's linked rooms (Tuya `room_id`, name,
   `linked`). **This list disappears once the relay is removed from the gateway.** Check it against
   the Danfoss app (relay page, linked rooms).
2. Note Hc3's last statistics in `danfoss_rooms/bridge/relay_shadow` (agreement, long episodes), for
   the record.
3. Map every linked room to a **coordinator room** (`danfoss_rooms/bridge/rooms`, by name): its
   `room_id`, and check that all its heads are members and on `zigbee2mqtt`. **A linked room still
   on a gateway cannot be read on this source** (it would stay unknown, which holds the relay and,
   after 30 min, applies the fail state ON; accepted, answer 5): note which ones, for the record.
4. Write the mapping down (local notes, no real identifiers in the repositories).

### 2. Pairing in Zigbee2MQTT

1. In the Danfoss app, remove Hc3 from its gateway. Note the time.
2. Power the relay again (boiler room still stopped: OFF / standby is harmless).
3. Factory reset: PROG and CH held together 20–25 s (design §2.1).
4. Open pairing in Zigbee2MQTT **for this join only** (one router or the coordinator, the shortest
   duration), press PROG. Close pairing as soon as the device has joined.
5. **What to look for** in Zigbee2MQTT (device page, "About", "Exposes", "Clusters"; or
   `zigbee2mqtt/bridge/devices`):
   - interview **completed**; `power_source` mains; `type` **Router**;
   - `manufacturer` / `model_id` as reported (probably a Tuya-style `_TZ3000_…` / `TS0001`, or a
     Danfoss string [H]); `software_build_id`, `date_code`;
   - endpoint 1 input clusters: **`genOnOff` (`0x0006`)** expected. If present, `supported: false`
     with "Automatically generated definition", and an expose `switch` with `state` (maybe
     `power_on_behavior`): **no converter needed**;
   - if the only application cluster is **`manuSpecificTuya` (`0xEF00`)**, or the device is
     "unsupported" with nothing to switch: the generated definition is useless. The draft external
     converter `docs/z2m/danfoss_014G2479.mjs` then applies, **after** filling its fingerprint from
     this interview, and only on Rémi's decision (it is not installed by this change);
   - any Danfoss manufacturer-specific cluster (attributes a timeout or a fail state could live in):
     note it, do not write it.
6. Rename it in Zigbee2MQTT with a friendly name **without `/`** (for example `Relais Hc3`).
7. Check Zigbee2MQTT's settings: availability **on** (so a lost relay shows `offline`;
   **still off on 23/12/2026**, a separate decision of Rémi: it covers the whole network and
   restarts Zigbee2MQTT); `cache_state`
   **on** (default; the heads' `heat_required` freshness relies on it). On the **relay only**, set the
   device option `retain: true` (Rémi's decision, answer 9): without it, a coordinator restart
   leaves the relay's state unknown until the relay changes, which in shadow mode may be never.
8. **Do not rely on `power_on_behavior`**: the page shows it, but the relay refuses it
   (`UNSUPPORTED_ATTRIBUTE`, 23/12/2026), so answer 3 (`on`) cannot be applied. A mains cut leaves the
   circuit in standby until the relay is commanded again.
9. Read only: the relay's page shows its `state`. **Do not toggle it** (the first command is step 5,
   supervised). Note the state read (`V0`).
10. Record the interview (clusters, exposes, firmware) in the local validation notes, IEEE address
   redacted.

### 3. Shadow on the Zigbee2MQTT source

1. In the coordinator add-on options, add (rooms = the mapping of step 1):

   ```json
   "relays_z2m": [{"device": "Relais Hc3", "rooms": ["<room_id>", "<room_id>"], "drive": false}]
   ```

   with `relay_drive` absent or `false`. If the relay's state came on `state_l1` (or another
   endpoint), set `"state_key": "state_l1"`. Restart the add-on.
2. The log says `boiler relay Relais Hc3 on zigbee2mqtt (rooms …): read only (shadow), never
   commanded`.
3. Check `danfoss_rooms/bridge/relays`: `mode: "shadow"`, `writes: "none"`; the relay's `name` and
   `reported` (= `V0`; if it is `null`, the relay's state is not retained: step 2.7); every linked
   room `resolved_by: "store"`, with its heads counted and
   `heads_unknown: 0` after a few minutes; `wanted` per rule; `drive.armed: false`,
   `drive.would_command`; alarms. Check that `bridge/relay_shadow` still carries the other relay.
4. Check that **no message** is published to `zigbee2mqtt/Relais Hc3/set` (MQTT listen on that topic).
5. Restart the coordinator add-on once more and check that `reported` comes back without anyone
   touching the relay (the retained state works).

### 4. Observation in shadow (from 23/12 until the boiler room restarts)

Watch, twice a day, `danfoss_rooms/bridge/relays`:

- `unknown_reason` and `stats.unknown_s`: the decision must be known almost all the time; a
  `demand_unknown` that lasts means a head that does not report `heat_required` within 2 h, or a
  room member missing from Zigbee2MQTT;
- `wanted.drive` and `drive.history`: the transitions the drive would make, and their number
  (`switches_last_hour` never at the cap); during the holidays the rooms are in setback, so few
  calls are expected;
- `reported`: it must not change by itself (`external_change` would mean a CH button, a power cut or
  another writer). A steady `reported` proves little: without a state report, such a change shows only
  after a `/get`. `relay_unavailable` must stay absent, which says something only with Zigbee2MQTT's
  `availability` enabled;
- the relay is **not** driven during this period: `off_with_demand` may appear and is expected.

Exit criteria (Rémi's call): at least 48 h with the decision known, every room resolved, no
unexplained relay change or unavailability, and the drive transitions judged plausible.

### 5. First supervised command (boiler room powered, Rémi present)

Follows `ha-danfoss-ally` `docs/first-write-procedure.md` (generic procedure): one device, one driver
of the live install, a baseline, an independent read-back, a way back, a record.

Preconditions: **relay entities in the `ha-danfoss-ally` Companion** that read
`danfoss_rooms/bridge/relays` (state, target, reason, alarms) are released and installed (answer 7;
a separate change, not this one): no real arming without them; the boiler room is back in service; Rémi in the boiler room; the manual way back to
service located and usable; the independent read-back chosen **before** the write: the building A
circuit's state at the boiler (pump, standby indication on the boiler's display, or an `ebusd`
message if one shows it, design §5.3), plus the relay itself (LED/contact).

1. **Baseline.** Read `reported` in `bridge/relays`, the relay's state in Zigbee2MQTT, and the
   circuit at the boiler. They must agree (OFF ↔ standby, ON ↔ running). Record `V0`.
2. **Arm.** In the add-on options: `"relay_drive": true` and `"drive": true` on Hc3 only. Restart.
   The log shows `drive ARMED`; `bridge/relays` shows `mode: "drive"`, `writes: "relay"`. At its
   first evaluation the coordinator sends the drive's wanted state if it is known (or nothing while
   `reason: "waiting"`).
3. **First command.** Read `drive.commanded`, `drive.pending`, then `drive.last_result:
   "confirmed"` within a minute; `reported` equal to `commanded`. At the boiler, the circuit must
   follow (standby ↔ running). A `not_following` alarm, or a boiler that does not follow while
   `reported` does: **stop** (step 6).
4. **One transition each way.** Prefer a **natural** transition: a linked room's comfort slot
   starting (relay ON after `on_delay_s`), then ending (OFF after `off_delay_s` and the guards). Read
   each at the boiler. Forcing a call by raising a room's setpoint is a head write, a second write
   under trial: it needs its own go-ahead from Rémi.
5. **Neighbours.** Only `zigbee2mqtt/Relais Hc3/set` and `/get` were published by the drive (MQTT
   listen); no head was written by it; the other relay is unchanged.
6. **Leave or disarm.** If everything followed, Rémi decides whether the drive stays armed (stage E,
   design §7: 24 h with no unexplained switch). Otherwise set `relay_drive` back to `false`, restart,
   and put the circuit in the state Rémi wants (step 7).
7. **Record** delays, read-backs and what each source showed in the local validation notes.

Stop at once and disarm if: the relay does not report the commanded state; the boiler does not
follow the relay; anything other than the relay is published by the drive; an alarm appears that
is not understood.

### 6. If the drive is not validated before the boiler room restarts (rentrée 04/01)

With the NC wiring, a relay left **OFF or unpowered keeps building A's circuit in standby**: rooms
cold. Before the restart, Rémi chooses, with his own go-ahead:

- **(a)** command the relay **ON** once, by hand, from Zigbee2MQTT's page (a write; the coordinator
  stays unarmed). The circuit then runs on the boiler's own programme; the relay keeps ON
  **until a mains cut, which puts it back in standby without any signal**: `relay_unavailable` does
  not exist while Zigbee2MQTT's `availability` is disabled, and `reported` may still say `ON`. Even
  with `availability`, a short cut can go unseen. So after any mains cut, and regularly while (a)
  lasts, read the relay (`/get` on `state`, or the refresh button of its Zigbee2MQTT page) and check
  the circuit at the boiler; if it reads OFF, command it ON again;
- **(b)** the manual way back to service in the boiler room;
- **(c)** the rollback of design §6.3: remove it from Zigbee2MQTT, reset, add it back to the Danfoss
  gateway, re-link its rooms from the list of step 1.

`power_on_behavior` is no help here: this relay does not support it (step 2.8).

### Proposed, not decided: periodic read of the relay

**Nothing below is coded; it needs Rémi's agreement.** The coordinator would publish `/get` on the
relay's state at a fixed interval, in shadow mode too, so that `reported` follows a relay that does
not report by itself:

- option `relay_z2m_read_interval_s`, **0 (off) by default**; 900 s suggested (the keep-alive's
  period), plus one read at start and after a broker reconnection;
- a read only, never a `/set`, in a function separate from the one that commands the relay;
- **no answer after 2 reads in a row: `reported` becomes unknown**. Without this rule the read would
  not reveal a relay without mains, since the last state does not age;
- cost: one small Zigbee exchange per relay and per interval. It changes the rule "shadow mode
  publishes nothing to the relay" into "shadow mode never commands the relay".

A mains cut would then show within about 30 min (no answer), or at the next read once mains is
back (`OFF`). It does not replace `availability`.

## Rémi's answers (21/12/2026)

No default of the code changes: every answer keeps the value already in place.

1. **Asymmetric guards: yes.** A switch to ON (safe state) is never delayed by the minimal delay or
   the cap; only ON → OFF is held back.
2. **Drive rule: the design's starting values** (`on_delay_s` 120, `off_delay_s` 900, `min_on_s` 600,
   `min_off_s` 300, one calling room is enough). To be adjusted after observation.
3. **`power_on_behavior`: `on`**, if Zigbee2MQTT exposes it (procedure step 2.8). **Not applicable**
   (23/12/2026): exposed, but refused by the relay.
4. **Manual change or CH button:** kept as is: the keep-alive restores the commanded state within
   15 min at most. The manual way back in the boiler room covers the real cases.
5. **Hc3's linked rooms still on a gateway:** their demand stays unknown, which triggers the fail
   state ON after 30 min. Accepted; Rémi confirms the list on Wednesday (step 1).
6. **Fail-safe delay: 30 min**, unchanged.
7. **Alarms:** before any real arming of the drive, the `ha-danfoss-ally` Companion must have relay
   entities that read `bridge/relays` (state, target, reason, alarms). Precondition of step 5
   (stage C); a separate change.
8. **Broker loss: accepted**, the relay keeps its last state.
9. **`retain: true`** on this relay only in Zigbee2MQTT: yes (step 2.7).
