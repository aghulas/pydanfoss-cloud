# Holiday edges

A holiday (`holiday/set`, with `enable_holidays`) changes the heads of its rooms at its start, at
its end, and when it is edited or cancelled. A head that is offline or loses the message at that
moment must not stay at the old setpoint: **each head owes the change until it is read back**.

**Not tried on a real head yet.** Everything below comes from the code and from simulated heads.

## How a change is followed

- What the room must become and the heads that owe it are stored in one write, before any head is
  written. They survive a restart and a broker outage. When the disk is full, a start waits and a
  request is refused, as nothing would undo them after a restart; an end is applied all the same.
- Each head is written, then followed exactly like the return of a hold
  ([`room-hold.md`](room-hold.md), "read back"): repeated 1 to 15 minutes apart, without limit,
  until a report matches and a read (`/get`) still does. A head that comes back online is tried at
  once. As with holds, keep the `availability` function of Zigbee2MQTT on.
- A head is never written again once it is read back: a dial turned later is kept. Turned before
  that (about half a minute after the write when all goes well), it can be overwritten.
- As with holds, a head on its schedule that still shows another setpoint after three writes is taken
  as set by somebody, unless it shows the holiday temperature.
- A head whose own limits exclude the holiday temperature is done at the nearest limit.
- At most four heads are written per pass, holds included; the others wait for the next pass.
- A head still owed is left out of `reconcile_drift`, which goes on for the others.

Until every head is read back, the room carries `transition` in `<base>/bridge/rooms`:

| Key | Meaning |
|---|---|
| `to` | The mode the heads are owed: `schedule`, `holiday`, or the one asked since |
| `since` | When the change was decided |
| `overdue` | Not complete after 15 minutes: something to alert on |
| `blocked` | Why nothing is written (`room not armed`, `holidays off`), or `null` |
| `heads_owed` | The members not read back yet |

## What comes meanwhile

- **A later request wins.** `room/set-mode`, `set-setpoint`, `set-schedule` and the others are
  accepted. The heads still owed then get the mode and setpoint asked instead, until they are read
  back. Two limits: other settings (`set-settings`) are not repeated, nor is a new week with
  `mode_change_keeps_schedule` on; and a setpoint asked for a room on its schedule is given to a
  head that comes back later even if the schedule has changed since. That head follows its
  schedule again at the next change.
- **A room set to another mode during the holiday** (`manual`, `pause`, `schedule`) keeps it until
  the holiday ends or is cancelled, and every head owes that mode from the request on. Then the room
  goes back to its schedule, whatever its mode, unless another holiday is still running on it. To
  keep it in `manual` or `pause`, ask again after the end. A `set-setpoint` alone does not count: the room is still on
  holiday, and goes back to its schedule at the end.
- **Overlapping holidays**: leaving one puts the room on the other running one, even if a request had
  taken the room out of that other one before.
- **A hold**: a holiday edge during an open hold writes nothing, the return of the hold takes the
  heads to it. A hold accepted while a change is still owed takes it over, since it needs every head
  on its schedule and owes each of them its own return.
- **A room that is not armed** is not written. Its change stays owed and goes on once it is armed.
- **`enable_holidays` turned off** stops the changes towards a holiday; a return goes on. A holiday
  still running at that moment is not ended by itself: cancel it, or set the mode of its rooms.
- A head taken out of the room, or a deleted room, owes nothing any more.

## Before going back to an older version

An older version drops the changes still owed. Wait until no room carries `transition`.
