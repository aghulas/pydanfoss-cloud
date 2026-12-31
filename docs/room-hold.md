# Room holds

A hold keeps one room at one setpoint until a given time, then gives the room back to whatever
must apply at that moment: its weekly schedule, or a holiday that started meanwhile. It is meant
for a short exception ("20 °C in this room until 18:00"). The weekly schedule is never modified.

**Closed by default.** Holds are refused unless `enable_holds` is on **and** the room is armed.

**Not tried on a real head yet.** Everything below comes from the code and from simulated heads.
In particular, whether a head keeps its weekly schedule across the mode change is not known: with
`mode_change_keeps_schedule` off (the default), the seven days are sent again with the return.

## Requests

`<base>/bridge/request/room/hold`

```json
{"hold_id": "a-unique-id", "room_id": "room-abcd1234", "setpoint": 20.0,
 "end": "2027-01-12T18:00:00+01:00", "transaction": "t-1"}
```

The answer comes as soon as the hold is stored; the heads are followed on `bridge/holds`. Nothing
is stored, and no head is written, when the hold is refused:

- the feature or the room is closed (`"status": "closed"`);
- `end` has no UTC offset, is past, or is further than `hold_max_duration_s` (12 h by default);
- the setpoint is off the 0.5 °C step or outside the range of one head;
- a head of the room is not reported or offline, or does not report that it follows its schedule;
- the coordinator has no schedule for the room, or the room is in pause, manual mode or on
  holiday;
- another hold is open on the room, or a write job is still running for it;
- the store cannot be written.

The same `hold_id` with the same content gets the current state back (`"duplicate": true`) and is
never applied twice, even after it ended. With another content it is refused.

`<base>/bridge/request/room/release-hold` with `{"hold_id": "..."}` ends a hold early. It can be
repeated without effect, and works with `enable_holds` off. An unknown id answers `"known":
false`. With `"abandon": true` the hold is closed **without any proof** that the heads went back:
only for a head that is gone for good.

Hold requests replayed by the broker as retained messages are ignored.

## Life of a hold

`<base>/bridge/holds` (retained, published only once the feature is on or a hold is stored) maps
each `hold_id` to its room, setpoint, times, `state`, `reason`, `overdue` and `heads`.

| `state` | Meaning |
|---|---|
| `active` | The hold runs. Each head is `pose` (being sent), `held` (reported), `failed` (not reported after three sends) or `replaced` (a `set-setpoint` came first) |
| `returning` | The hold is over. Each head is `owed` or `returned` |
| `closed` | Every head was read back, or the hold was abandoned (`reason`). Kept seven days |

- **A value reported once is never sent again**: someone turning the dial keeps their setting
  until the hold ends. Drift reconciliation ignores the mode and the setpoint of a held room.
- **Every head is owed a return**, stored on disk before the first write to it. A return is sent
  again, further and further apart (1 to 15 minutes) and without limit, until the head is read
  back. It is resumed after a restart, a broker outage, or when the head comes back online.
- **Read back** means: the head is online, a report received after the write matches, a read
  (`/get`) is then sent, and a later report still matches. Zigbee2MQTT repeats its last known
  state in every message, so this is strong evidence, not proof. Keep the `availability` function
  of Zigbee2MQTT on: without it, a head that is gone still looks online and its remembered state
  can be mistaken for an answer. The mode must match, and the setpoint of the schedule too; if
  only the setpoint still differs after three sends, it is taken as somebody's choice, unless it
  is still the held value.
- `overdue` turns true when a return is not complete after 15 minutes: something to alert on. A
  room that is no longer armed, or no longer in the store, is never written: its return stays owed
  and `blocked` says why.

A hold ends at `end`, on `release-hold`, on `room/set-mode` or `room/restore-schedule` (the room
then takes the mode requested), or when the coordinator starts with `enable_holds` off. If the
system clock goes backwards, a hold ends early (`reason` `clock`) rather than late.

While a hold is open, requests that would change the heads of the room, its schedule or `preheat`
are refused (`set-members`, `delete`, `disarm`, `set-schedule`, `set-comfort-setback`). During the
hold, `set-setpoint` reaches the heads but is not kept after it; during the return it is refused
too. A holiday that starts during a hold applies at its end.

Once a hold is closed, the room is back in the hands of the other functions, with their own
limits. The start and the end of a holiday are repeated until each head is read back, in the same way
as a return ([`holiday-transitions.md`](holiday-transitions.md)).

At most four heads are written per pass, returns first; the others wait for the next pass.

## Before going back to an older version

An older version does not know holds and drops them from the store. Release the holds and wait
until they are `closed` first.
