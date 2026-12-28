# Reading the schedule held by a head: loss, and check after a write

**Status: the read is proven on one real head (28/12/2026). What a head without a schedule answers
is still assumed.**

Danfoss states that a head loses its weekly schedule and its clock at every power cycle (battery
change) or firmware update, and that the gateway must write them again
([AU417130778872en-000201](https://assets.danfoss.com/documents/latest/602270/AU417130778872en-000201.pdf),
§1.2 and §3.1). Zigbee2MQTT sets the clock again by itself. Nobody writes the schedule again.

`--detect-schedule-loss` (`detect_schedule_loss` in `options.json`, `DANFOSS_DETECT_SCHEDULE_LOSS`)
is **off by default**. It only reads: `/get`, never `/set`. It repairs nothing.

## How it decides

1. **Signal**: `invalid_clock_information` in `system_status_code`, a `device_announce` or
   `device_joined` event, or the head going from offline to online. A signal is never a verdict.
2. **Read**: two minutes later, `/get {"schedule_monday": ""}`, then the other weekdays, each one
   after the previous answer, one head at a time. Only heads that are online, in an armed room, in `schedule` mode, with a stored schedule. The others wait.
3. **Verdict**, from the head's own answers:
   - an empty weekday: `lost` (a written day always has its 00:00 transition);
   - weekdays with transitions: the schedule is there, the head leaves the list;
   - no answer after three reads: `unknown`. A loss already proven stays `lost`.

Zigbee2MQTT repeats its cache in every message, so a value counts only if it changes during the
read. The day held in the cached `weekly_schedule` is never the next one asked: any other day changes
that field, even when the day is empty. An empty value in the cache proves nothing.

`schedule_<day>` needs Zigbee2MQTT 2.14.4 or later. With an older version the verdict is `unknown`.

`lost` and `unknown` heads are read again every six hours, and after a schedule write.

## Output

`<base>/bridge/schedule_watch`, retained, sent on change:

```json
{"heads": {"<address>": {"status": "lost", "reason": "clock_lost", "since": "2027-01-11T08:12:00+01:00",
  "empty_days": ["monday"], "different_days": [], "name": "head_1", "room_id": "room-1234"}}}
```

`status`: `pending`, `lost` or `unknown` (more with the check after a write, below). An empty `heads` means nothing is under watch, not that
every schedule was checked. The view is taken back at restart. Turning the option off leaves the
last message on the broker.

## Limits

- The signals can be missed while the coordinator is stopped or disconnected.
- A head whose signals are all missed is never read: this is not a periodic audit.
- Found by review, to be corrected before the options are turned on for every room: a `lost` head can
  leave the list after one non-empty day and six silent ones; during a write to a whole room, a head
  being read can show `different` until its next read; a head that left the network while the
  coordinator was stopped stays listed; if the broker comes back more than 30 seconds after the
  start, the saved view can be replaced by an empty one.
- The content of the days is compared with the stored schedule only with
  `--verify-schedule-writes` (below).

## Check after a schedule write

**Status: synthetic tests only. Not tried after a real write.**

The response to a schedule request says that each head confirmed its *mode*. It does not say that
the seven days arrived. `--verify-schedule-writes` (`verify_schedule_writes`,
`DANFOSS_VERIFY_SCHEDULE_WRITES`), **off by default**, reads them back. It works without
`--detect-schedule-loss`.

Two minutes after the last day was sent, the seven days are read as above, one head at a time, and
compared with the stored schedule. The result is on `bridge/schedule_watch`, with
`"reason": "written"`:

| `status` | Meaning |
|---|---|
| `pending` | written, not read yet |
| `verified` | the seven answers match. Not read again until the next write or signal |
| `different` | at least one answer differs: see `different_days` (and `empty_days`). Read again every six hours |
| `unknown` | after three tries, at least one day had no answer and none differed |

Silence is never counted as a success. Nothing is written again automatically: use
`room/restore-schedule`. The comparison is about what the head applies: repeated entries that change
nothing are ignored.

Expect about two minutes per head (one day per tick), so a check of many rooms takes a while. A room
in another mode (manual, pause, holiday) is checked once it is back in `schedule` mode.

## Writing day by day

**Status: synthetic tests only. Not tried on a real head.**

`--schedule-day-writes` (`schedule_day_writes`, `DANFOSS_SCHEDULE_DAY_WRITES`), **off by default**,
sends `{"schedule_monday": "00:00/17 08:00/21 18:30/17"}` instead of `weekly_schedule`, only to heads
whose `bridge/devices` entry exposes the seven properties as writable. According to the Zigbee2MQTT
converter, such a write is kept for a sleeping head, while a failed `weekly_schedule` is dropped.

Zigbee2MQTT shows the text it sent before the head has it. With this option, `reported_schedules` in
`room/get-schedule` therefore comes only from `weekly_schedule`, which is filled by real answers.

Two things to know before using it:

- The answer to the schedule request is a weaker proof than with `weekly_schedule`: on a head already
  in `schedule` mode, the echo of the first day is enough for `applied`. Only `verified` tells that
  the head holds the seven days, so turn `--verify-schedule-writes` on as well.
- Wait for `verified` before changing the same room again: a day kept for a sleeping head could
  reach it after a newer one (read in Zigbee2MQTT's library, not observed).

Trial: one head, in a room in `schedule` mode, with both options on. Change the comfort temperature
by 0.5 °C, expect `verified`, then put it back and expect `verified` again.

## Supervised trial of the loss detection, before turning it on for every room

One head, in a room in `schedule` mode, with the owner on site.

1. **Read only, nothing removed. Done on 28/12/2026** (one head, one day, Zigbee2MQTT 2.14.4, head
   held at a fixed setpoint). `/get {"weekly_schedule": ""}`: no visible answer in 12 minutes.
   `/get {"schedule_monday": ""}`: answer within two seconds, equal to the stored schedule, although
   the cache showed an empty monday.
2. Turn the option on. Remove the batteries for one minute, put them back.
3. Record: which signal arrives, after how long, and **what a head without a schedule answers**.
   An empty `transitions` list is assumed, not proven. If the head does not answer at all, the
   verdict will be `unknown`, and the rule must be reviewed.
4. Expected: `lost` on `bridge/schedule_watch`.
5. Send `room/restore-schedule`. Expected: the head leaves the list after a new read.
6. Check the head's other settings (limits, child lock, exercise day), to know whether they are
   lost too.
