# Detecting a head that lost its schedule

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
  "empty_days": ["monday"], "name": "head_1", "room_id": "room-1234"}}}
```

`status`: `pending`, `lost` or `unknown`. An empty `heads` means nothing is under watch, not that
every schedule was checked. The view is taken back at restart. Turning the option off leaves the
last message on the broker.

## Limits

- The signals can be missed while the coordinator is stopped or disconnected.
- A head whose signals are all missed is never read: this is not a periodic audit.
- The content of the days is not compared with the stored schedule.

## Supervised trial, before turning it on for every room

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
