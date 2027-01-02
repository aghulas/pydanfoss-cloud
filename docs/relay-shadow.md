# Boiler relay shadow mode (`bridge/relay_shadow`)

Stage B of the boiler relay design (`ha-danfoss-ally/docs/archive/relay-zigbee.md` §4.2–§4.4, §6.2,
§7; `ha-danfoss-ally/docs/roadmap.md` §2.3). The room coordinator computes, for each boiler relay that
`danfoss2mqtt` publishes, the ON/OFF decision it **would** take from the heat demand of the
relay's linked rooms, compares it with the relay state the cloud reports, and measures what a
different rule would have saved. **It writes nothing**: no relay command, no `/set`, no request
topic. Code: `src/pydanfoss_cloud/relay_shadow.py` (pure, no transport), wired in
`room_coordinator.py`.

For a relay paired to **Zigbee2MQTT** (no `bridge/relays`, no `danfoss.room_id`, no definition),
see `docs/relay-zigbee2mqtt.md`: option `relays_z2m`, topic `bridge/relays`, and the drive stage
(closed by default). This page covers the `danfoss2mqtt` source only, which keeps running for the
relays still on a gateway.

## Inputs (read only, local broker)

All from the `relay_shadow_source` prefix (default `danfoss2mqtt`). No cloud or tunnel request is
added: the coordinator only subscribes to `<source>/#` on the broker it already uses.

| Topic | Use |
|---|---|
| `<source>/bridge/state` | `offline` makes every relay unknown (`source_offline`) |
| `<source>/bridge/devices` | heads and relays; a head's Tuya room from `danfoss.room_id`; a relay's home from `danfoss.home_id` |
| `<source>/bridge/rooms` | schedule groups, used only to match a room **by name** when the bridge publishes no `danfoss.room_id` |
| `<source>/bridge/relays` | relay → `[{room_id, name, linked}]` (Tuya rooms) |
| `<source>/<head>` | `heat_required` (DP 162), the only signal that votes; `adaptation_run_status`, `local_temperature`, `occupied_heating_setpoint`, `preheat_status` / `programming_operation_mode`, `radiator_covered`, `external_measured_room_sensor`, `regulation_setpoint_offset` only serve to discount an adaptation run |
| `<source>/<relay>` | `state` / `relay_on` (DP 1), the reported relay state |
| `<source>/<device>/availability` | an offline head does not vote; an offline relay is unknown |

The shadow keeps its own copy of these devices. They never enter the coordinator's fleet, so none
of them can become the target of a coordinator write.

**Room → heads.** `danfoss2mqtt` publishes each head's Tuya room as `danfoss.room_id` on
`bridge/devices` (added with this stage). With it, every head of a linked room is found, grouped or
isolated (`resolved_by: "room_id"`), and a linked room that holds no head is idle. The path is
chosen per relay home: exact as soon as one head of that home carries `danfoss.room_id`. The
relay's linked-room ids and the heads' room ids are the same Tuya room ids (type 4); this was
checked read-only on the live broker on 2026-12-21. With an older bridge, rooms are matched to schedule groups by
name, case-folded and alphanumerics only, as the Companion does (`resolved_by: "name"`). An
unmatched or ambiguous name makes the room unknown. The name path cannot see an isolated head, and
an isolated head is what kept a relay ON in December, so the comparison is meaningful only once
`danfoss2mqtt` runs the release that publishes `danfoss.room_id`.

## Decision (never guessed)

- **Head.** It *calls* when it is online, its last `heat_required` is fresher than
  `input_stale_s`, and it is true. A state message without `heat_required` does not refresh it: the
  bridge leaves the key out when a poll did not read DP 162. It is *idle* when online, fresh and false. It is *offline* (no vote) when
  its availability or descriptor says so. Anything else is *unknown*. `pi_heating_demand` and
  `running_state` do not vote.
- **Adaptation run.** To learn its valve, a head opens it and reports `heat_required` whatever the
  room needs. Its demand is discounted (the head is *idle*, and counted in `heads_adaptation_only`)
  only when **one** state message proves all of the following (`z2m_contract.is_adaptation_only`):
  - `adaptation_run_status` is `in_progress` or `lost_in_progress`;
  - `local_temperature` is at least **2 °C above** `occupied_heating_setpoint`, plus
    `regulation_setpoint_offset` when positive (2.5 °C, its maximum, when not reported);
  - preheat is not enabled: `programming_operation_mode` is `setpoint` or `schedule`, and
    `preheat_status` is not true. During a preheat the active setpoint may still be the setback, and
    a false `preheat_status` proves nothing (Zigbee2MQTT configures no report for it). So a head in
    `schedule_with_preheat` is never discounted; one held at a holiday setpoint is;
  - `radiator_covered` is not true, unless `external_measured_room_sensor` holds a value. When it
    does, the lower of the two temperatures is used.

  The demand outlives the run: a head reports the end of its run one or two reports (57 to 121 s,
  measured on 63 runs) before it drops `heat_required`. That tail is discounted too, for at most
  240 s (`ADAPTATION_TAIL_S`) after the last message that showed the run with a demand, while each
  message reports an ended run and proves the three other conditions. The first message that does
  not (no demand, a setpoint raised, a value missing) ends the tail for good. A tail whose run was
  not seen (start, reconnection) is not discounted.

  Otherwise the demand counts: a value missing, a temperature near the setpoint, a room below it.
  So an adaptation run in a room close to its setpoint still calls. The head is idle rather than
  unknown because an unknown demand ends in the drive stage's fail state (ON).
- **Linked room.** It calls when one head calls. It is idle when every voting head is idle.
  Otherwise it is unknown: an unknown head, every head offline, or the room not resolved by name. Unlinked
  rooms are listed but never vote.
- **Relay, for a rule with `min_rooms_calling = k`.** The relay is wanted ON when `k` rooms are known
  to call. It is OFF when the known calling rooms plus the unknown rooms stay below `k`.
  Otherwise it is unknown. With no linked room it is OFF.
- **Hysteresis**, per rule (`step_decision`). The first known demand is adopted at once. A change is
  followed once it has lasted `on_delay_s` / `off_delay_s` **and** the current state has been held
  `min_on_s` / `min_off_s`. An unknown demand freezes the decision and drops a pending change.

| Rule (default) | `min_rooms_calling` | `on_delay_s` | `off_delay_s` | `min_on_s` | `min_off_s` | Why |
|---|---|---|---|---|---|---|
| `baseline` | 1 | 0 | 0 | 0 | 0 | The rule observed on the real cloud relays (stage A, 2026-12-05 → 12-13) |
| `min_rooms_2` | 2 | 0 | 0 | 0 | 0 | "More than one room" (design §8, question 8) |
| `hysteresis` | 1 | 120 | 900 | 600 | 300 | The starting values of the design, §4.3 |

`baseline` is always evaluated and always first. It is the rule compared with the cloud, except that
adaptation runs are discounted: a relay the cloud switches on for one shows as a disagreement. The
other variants come from `relay_shadow_variants`.

## Statistics (time-weighted)

The coordinator evaluates on its tick (15 s by default). The time between two evaluations is
credited to what was true at the first one. Each interval is capped at 300 s; the rest is counted
as `unknown_s.gap`. The window starts when the coordinator starts (`since`). The counters are in
memory and **restart with the coordinator**.

- **Agreement** is measured on the time when both the baseline and the reported state are known:
  `agreement = agree_s / known_s`.
- **Lag.** The bridge reads heads and relays on its poll, and the cloud switches the relay a little
  after the heads. So every transition starts with a short disagreement. An episode that lasts no
  longer than `lag_tolerance_s` is counted in `lag_s`, and
  `agreement_lag_tolerant = (agree_s + lag_s) / known_s`. Longer episodes are counted in
  `long_episodes`, and the last 10 are listed so that each one can be explained.
- **Savings**, per rule, on the time when that rule and the relay are both known:
  `saved_on_s = real_on_s − on_s`, and `saved_ratio = saved_on_s / real_on_s`. A negative value
  means more ON time than the cloud.

## Payload

`<base>/bridge/relay_shadow`, retained, JSON. `<base>` is `danfoss-rooms` by default; the live
add-on uses `danfoss_rooms`. The topic is republished on every decision change, and at least every
60 s.

```json
{
  "mode": "shadow",
  "writes": "none",
  "source": "danfoss2mqtt",
  "source_online": true,
  "since": 1766300000,
  "ts": 1766386400,
  "valid_for_s": 900,
  "input_stale_s": 900.0,
  "lag_tolerance_s": 300.0,
  "rules": {
    "baseline": {"min_rooms_calling": 1, "on_delay_s": 0.0, "off_delay_s": 0.0, "min_on_s": 0.0, "min_off_s": 0.0},
    "min_rooms_2": {"min_rooms_calling": 2, "on_delay_s": 0.0, "off_delay_s": 0.0, "min_on_s": 0.0, "min_off_s": 0.0},
    "hysteresis": {"min_rooms_calling": 1, "on_delay_s": 120, "off_delay_s": 900, "min_on_s": 600, "min_off_s": 300}
  },
  "relays": {
    "<relay dev_id>": {
      "name": "<relay friendly name>",
      "reported": "ON",
      "wanted": {"baseline": true, "min_rooms_2": false, "hysteresis": true},
      "agree": true,
      "unknown_reason": null,
      "rooms": [
        {"room_id": "<Tuya room id>", "name": "<room>", "linked": true, "calling": true,
         "resolved_by": "room_id", "heads": 2, "heads_calling": 1, "heads_unknown": 0, "heads_offline": 0,
         "heads_adaptation_only": 0},
        {"room_id": "<Tuya room id>", "name": "<room>", "linked": false}
      ],
      "stats": {
        "observed_s": 86400, "known_s": 86000, "agree_s": 85200, "disagree_s": 800, "lag_s": 500,
        "agreement": 0.9907, "agreement_lag_tolerant": 0.9965,
        "unknown_s": {"demand_unknown": 400},
        "real_on_s": 30000, "real_switches": 12,
        "episodes": 13, "long_episodes": 1, "open_episode_since": null,
        "last_episodes": [
          {"start": 1766340000, "end": 1766340300, "duration_s": 300,
           "baseline": "OFF", "reported": "ON", "rooms_calling": []}
        ]
      },
      "variants": {
        "baseline": {"known_s": 86000, "on_s": 29800, "real_on_s": 30000, "saved_on_s": 200, "saved_ratio": 0.0067, "switches": 12},
        "min_rooms_2": {"known_s": 85000, "on_s": 12000, "real_on_s": 29700, "saved_on_s": 17700, "saved_ratio": 0.596, "switches": 6},
        "hysteresis": {"known_s": 86000, "on_s": 31000, "real_on_s": 30000, "saved_on_s": -1000, "saved_ratio": -0.0333, "switches": 8}
      }
    }
  }
}
```

- `wanted.<rule>` and `agree` are `null` when unknown. `reported` is never inferred: it is `null`
  unless the relay itself reported a state.
- `unknown_reason` is one of `source_offline`, `links_unknown` (no `bridge/relays` yet),
  `relay_state_unknown`, `relay_offline`, `relay_stale`, or `demand_unknown`. The same keys, plus
  `gap`, are used in `stats.unknown_s`.
- Times are in seconds, rounded; `since`, `ts`, `start` and `end` are Unix times. The coordinator
  leaves the message retained when it stops: a reader treats it as unknown once
  `ts + valid_for_s` has passed.

## Options

| Option (`options.json`) | Env | CLI | Default |
|---|---|---|---|
| `relay_shadow` | `DANFOSS_RELAY_SHADOW` | `--no-relay-shadow` | `true` (read and compute only) |
| `relay_shadow_source` | `DANFOSS_RELAY_SHADOW_SOURCE` | `--relay-shadow-source` | `danfoss2mqtt` |
| `relay_shadow_variants` | `DANFOSS_RELAY_SHADOW_VARIANTS` (JSON) | — | `min_rooms_2`, `hysteresis` |
| `relay_shadow_input_stale_s` | `DANFOSS_RELAY_SHADOW_INPUT_STALE_S` | `--relay-shadow-input-stale-s` | 900 |
| `relay_shadow_lag_tolerance_s` | `DANFOSS_RELAY_SHADOW_LAG_TOLERANCE_S` | `--relay-shadow-lag-tolerance-s` | 300 |

Variant format: `[{"name": "three", "min_rooms_calling": 3, "on_delay_s": 0, "off_delay_s": 600,
"min_on_s": 0, "min_off_s": 0}]`. Names must be unique, and `baseline` is reserved.

## What the HA Companion would need (not done here)

The Companion only reads the broker. To show the shadow, it would:

1. Subscribe to `<coordinator base>/bridge/relay_shadow`, the coordinator prefix it already reads
   (`danfoss_rooms` on the live install). Treat the message as unavailable once
   `ts + valid_for_s` has passed.
2. Match `relays.<dev_id>` to the relay device it already has from `danfoss2mqtt/bridge/devices`.
3. Expose, per relay, read only:
   - a `binary_sensor` "shadow wanted" (`wanted.baseline`, unavailable when null);
   - a `binary_sensor` "shadow agrees" (`agree`);
   - a sensor "agreement" in % (`stats.agreement_lag_tolerant`, raw `agreement` as an attribute);
   - per variant, a sensor "ON time saved" in % (`variants.<rule>.saved_ratio`), with
     `saved_on_s` in seconds as an attribute;
   - the rooms and the last long episodes as attributes, or in the panel.
4. Optional: a Repairs issue while `stats.open_episode_since` is older than 30 min. That is alarm 3
   or 4 of the design (§5.4), in observation only.

No write service, no switch, no select: the relay stays driven by the cloud until stage E.
