"""Read the weekly schedule held by a Zigbee2MQTT head (read only, no network, testable).

Two uses, each with its own option: detect a head that lost its schedule (``detect_loss``) and
check the seven days after a schedule write (``verify_writes``).

Danfoss states that a head loses its schedule and its clock at every power cycle or firmware
update (AU417130778872en-000201, §1.2 and §3.1). Nothing on ``bridge/rooms`` shows it: the head
may still report the schedule mode.

Two steps, so that a hint is never published as a fact:

1. A **signal** makes a head worth checking: ``invalid_clock_information`` in
   ``system_status_code``, a ``device_announce`` / ``device_joined`` event, or its return online.
2. A **read** decides: the coordinator sends ``/get {"schedule_<day>": ""}`` to that one head, one
   weekday after the other. The verdict comes from the head's own answers only. On real hardware
   the whole-week read (``weekly_schedule``) got no answer, the one-day read did (28/12/2026).

Zigbee2MQTT repeats its cache in every state message, so a value proves something only when it
CHANGES during a read. Each answer replaces ``weekly_schedule`` with the day it is about: asking
for a day other than the cached one makes even an unchanged or empty day visible. A read that
changes nothing is ``unknown``, never "schedule present".

After a write, the seven answers are compared with the stored schedule: ``verified`` needs all
seven to match, one that differs is ``different``, a missing answer is ``unknown``.

This module never writes: repairing the head stays a user action (``room/restore-schedule``).
"""

from __future__ import annotations

import json
import math
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field
from typing import Any

from .write_job import Z2M_SCHEDULE_DAY_NAMES

CLOCK_LOST_CODE = "invalid_clock_information"
ANNOUNCE_EVENTS = frozenset({"device_announce", "device_joined"})

REASON_CLOCK = "clock_lost"
REASON_ANNOUNCE = "announce"
REASON_ONLINE = "back_online"
REASON_WRITTEN = "written"  # a schedule was sent, no sign of a restart

STATUS_PENDING = "pending"  # a signal was seen, no verdict yet
STATUS_LOST = "lost"  # the head itself answered with an empty day
STATUS_UNKNOWN = "unknown"  # the head gave no usable answer
STATUS_DIFFERENT = "different"  # the head itself answered with other transitions
STATUS_VERIFIED = "verified"  # the seven days answered equal the stored schedule
_FAULTS = frozenset({STATUS_LOST, STATUS_DIFFERENT})
_STATUSES = frozenset({STATUS_PENDING, STATUS_UNKNOWN, STATUS_VERIFIED}) | _FAULTS

SETTLE_S = 120.0  # let Zigbee2MQTT set the clock, or a schedule write end, before reading
ANSWER_TIMEOUT_S = 180.0  # per day asked: a sleeping head answers late
RETRY_S = 600.0
MAX_ATTEMPTS = 3
RECHECK_S = 6 * 3600.0  # ``lost`` / ``unknown`` heads are read again at this pace
QUIET_S = 3600.0  # a radio signal is ignored this long after a schedule was read as present

# ``away_or_vacation`` can also be reported and is always empty: it must not count.
_WEEKDAYS = frozenset(Z2M_SCHEDULE_DAY_NAMES.values())

# A day as ``((minutes, °C), ...)``: what the head applies, whatever the way it is written.
DaySteps = tuple[tuple[int, float], ...]


def day_steps(transitions: Any) -> DaySteps | None:
    """Normalise a day of transitions, as sent (``/set``) or as answered; None if unreadable.

    At one same time the last entry counts, and an entry that changes nothing is dropped.
    """
    if not isinstance(transitions, list):
        return None
    at: dict[int, float] = {}
    for item in transitions:
        if not isinstance(item, Mapping):
            return None
        minutes = item.get("time", item.get("transition_time"))
        celsius = item.get("heating_setpoint", item.get("heat_setpoint"))
        try:
            at[int(minutes)] = round(float(celsius), 1)
        except (TypeError, ValueError):
            return None
    out: list[tuple[int, float]] = []
    for minutes in sorted(at):
        if not out or out[-1][1] != at[minutes]:
            out.append((minutes, at[minutes]))
    return tuple(out)


def _known_days(raw: Any) -> list[str]:
    return [d for d in raw if d in _WEEKDAYS] if isinstance(raw, list) else []


@dataclass
class _Watch:
    reason: str
    since: str
    due: float
    status: str = STATUS_PENDING
    attempts: int = 0
    empty_days: list[str] = field(default_factory=list)
    different_days: list[str] = field(default_factory=list)


@dataclass
class _Read:
    addr: str
    day: str  # weekday asked last
    deadline: float
    days: dict[str, DaySteps] = field(default_factory=dict)  # weekday -> answer


class ScheduleWatch:
    """State of the check, one head read at a time. The caller holds its own lock."""

    def __init__(self, *, detect_loss: bool = True, verify_writes: bool = False) -> None:
        self._detect_loss = detect_loss
        self._verify_writes = verify_writes
        self._watch: dict[str, _Watch] = {}
        self._read: _Read | None = None
        self._clock_lost: dict[str, bool] = {}
        # Last ``weekly_schedule`` seen per head (None: messages seen, never with that key).
        self._last_week: dict[str, str | None] = {}
        self._present_at: dict[str, float] = {}

    # --- inputs --------------------------------------------------------------------------------

    def signal(self, addr: str, reason: str, *, now: float, since: str) -> None:
        """A hint that ``addr`` may have restarted."""
        if not self._detect_loss:
            return
        if reason != REASON_CLOCK:
            present_at = self._present_at.get(addr)
            if present_at is not None and now - present_at < QUIET_S:
                return
        entry = self._watch.get(addr)
        if entry is None:
            self._watch[addr] = _Watch(reason=reason, since=since, due=now + SETTLE_S)
            return
        if entry.status == STATUS_PENDING and reason != REASON_CLOCK:
            return  # already queued: repeated announces must not push the read back for ever
        if entry.reason == REASON_WRITTEN:
            entry.reason, entry.since = reason, since
        elif reason == REASON_CLOCK:
            entry.reason = reason
        self._restart(addr, entry, now)

    def schedule_written(self, addr: str, *, now: float, since: str) -> None:
        """A schedule was sent to ``addr``: check it, or read again a head under watch."""
        entry = self._watch.get(addr)
        if entry is None:
            if self._verify_writes:
                self._watch[addr] = _Watch(reason=REASON_WRITTEN, since=since, due=now + SETTLE_S)
            return
        if entry.reason == REASON_WRITTEN or entry.status == STATUS_VERIFIED:
            entry.reason, entry.since = REASON_WRITTEN, since
        self._restart(addr, entry, now)

    def _restart(self, addr: str, entry: _Watch, now: float) -> None:
        entry.attempts = 0
        entry.due = now + SETTLE_S
        if entry.status == STATUS_VERIFIED:
            entry.status = STATUS_PENDING
        if self._read is not None and self._read.addr == addr:
            self._read = None

    def observe(self, addr: str, payload: Mapping[str, Any], *, now: float, since: str) -> None:
        """Take one state message of ``addr``."""
        code = payload.get("system_status_code")
        if isinstance(code, str):
            lost = CLOCK_LOST_CODE in {c.strip() for c in code.split(",")}
            if lost and not self._clock_lost.get(addr, False):
                self.signal(addr, REASON_CLOCK, now=now, since=since)
            self._clock_lost[addr] = lost

        week = payload.get("weekly_schedule")
        text = json.dumps(week, sort_keys=True) if isinstance(week, Mapping) else None
        known = addr in self._last_week
        changed = known and text is not None and text != self._last_week[addr]
        if text is not None or not known:
            self._last_week[addr] = text
        read = self._read
        if not changed or read is None or read.addr != addr or not isinstance(week, Mapping):
            return
        days, transitions = week.get("days"), week.get("transitions")
        steps = day_steps(transitions)
        if not isinstance(days, list) or steps is None:
            return  # unreadable: not an answer
        for day in days:
            if day in _WEEKDAYS:
                read.days[day] = steps

    def forget(self, addr: str) -> None:
        """``addr`` left the Zigbee network."""
        self._watch.pop(addr, None)
        self._clock_lost.pop(addr, None)
        self._last_week.pop(addr, None)
        self._present_at.pop(addr, None)
        if self._read is not None and self._read.addr == addr:
            self._read = None

    def keep_only(self, known: Collection[str]) -> None:
        """Forget the heads restored from a previous run that are no longer on the network."""
        for addr in [a for a in self._watch if a not in known]:
            self.forget(addr)

    # --- decision ------------------------------------------------------------------------------

    def step(
        self,
        readable: Collection[str],
        *,
        now: float,
        expected: Mapping[str, Mapping[str, DaySteps]] | None = None,
    ) -> tuple[tuple[str, str] | None, list[str]]:
        """Advance; return ``((head, weekday) to ask now, heads newly ``lost`` or ``different``)``.

        ``readable``: heads online, in an armed room that follows a stored schedule. The others
        keep waiting: outside the schedule mode, an empty week is not a fault.
        ``expected``: stored week per head, for ``verify_writes``.
        """
        newly_lost: list[str] = []
        read = self._read
        if read is not None:
            if read.addr not in readable:
                self._read = None  # interrupted: not counted as an attempt
                if (entry := self._watch.get(read.addr)) is not None:
                    entry.attempts -= 1
            elif len(read.days) == len(_WEEKDAYS) or now >= read.deadline:
                self._read = None
                if self._conclude(read, now, (expected or {}).get(read.addr)):
                    newly_lost.append(read.addr)
            elif read.day in read.days:
                read.day = self._next_day(read.addr, read.days)
                read.deadline = now + ANSWER_TIMEOUT_S
                return (read.addr, read.day), newly_lost
        if self._read is not None:
            return None, newly_lost

        due = [a for a, w in self._watch.items() if a in readable and w.due <= now]
        if not due:
            return None, newly_lost
        addr = min(due, key=lambda a: self._watch[a].due)
        self._watch[addr].attempts += 1
        day = self._next_day(addr, ())
        self._read = _Read(addr=addr, day=day, deadline=now + ANSWER_TIMEOUT_S)
        return (addr, day), newly_lost

    def _next_day(self, addr: str, answered: Collection[str]) -> str:
        """A weekday not answered yet, not the cached one: its answer could change nothing."""
        text = self._last_week.get(addr)
        cached = json.loads(text).get("days") if text else None
        left = [d for d in Z2M_SCHEDULE_DAY_NAMES.values() if d not in answered]
        return next((d for d in left if not isinstance(cached, list) or d not in cached), left[0])

    def _conclude(
        self, read: _Read, now: float, expected: Mapping[str, DaySteps] | None = None
    ) -> bool:
        """Record the verdict of a finished read; True when the head is newly at fault."""
        entry = self._watch.get(read.addr)
        if entry is None:
            return False
        compare = self._verify_writes and expected is not None
        answered = [d for d in Z2M_SCHEDULE_DAY_NAMES.values() if d in read.days]
        empty = [d for d in answered if read.days[d] == ()]
        other = [d for d in answered if compare and expected and read.days[d] != expected.get(d)]
        if empty or other:
            # A written day always has at least its 00:00 transition: empty is never normal.
            # Right after a write, it means the day did not arrive, not that the head restarted.
            status = STATUS_LOST if empty and entry.reason != REASON_WRITTEN else STATUS_DIFFERENT
            newly = entry.status != status
            entry.status, entry.empty_days, entry.different_days = status, empty, other
            entry.attempts, entry.due = 0, now + RECHECK_S
            return newly
        if compare and len(answered) == len(_WEEKDAYS):
            entry.status, entry.empty_days, entry.different_days = STATUS_VERIFIED, [], []
            entry.attempts, entry.due = 0, math.inf  # until the next write or signal
            self._present_at[read.addr] = now
            return False
        complete = len(answered) == len(_WEEKDAYS)
        # A proven fault is cleared by the seven days only, never by some of them.
        if not compare and (complete or (answered and entry.status not in _FAULTS)):
            del self._watch[read.addr]
            self._present_at[read.addr] = now
            return False
        if entry.attempts < MAX_ATTEMPTS:
            entry.due = now + RETRY_S
            return False
        if entry.status not in _FAULTS:  # silence does not clear a proven fault
            entry.status = STATUS_UNKNOWN
        entry.attempts, entry.due = 0, now + RECHECK_S
        return False

    # --- output --------------------------------------------------------------------------------

    def view(self) -> dict[str, dict[str, Any]]:
        """Heads under watch, by address (without ``verify_writes``, a healthy head is absent)."""
        return {
            addr: {
                "status": w.status,
                "reason": w.reason,
                "since": w.since,
                "empty_days": list(w.empty_days),
                "different_days": list(w.different_days),
            }
            for addr, w in sorted(self._watch.items())
        }

    def restore(self, heads: Any, *, now: float) -> None:
        """Take back a previous run's view, so a restart does not hide a loss."""
        if not isinstance(heads, Mapping):
            return
        for addr, raw in heads.items():
            if addr in self._watch or not isinstance(raw, Mapping):
                continue
            status = raw.get("status")
            if status not in _STATUSES:
                continue
            self._watch[addr] = _Watch(
                reason=str(raw.get("reason") or ""),
                since=str(raw.get("since") or ""),
                due=math.inf if status == STATUS_VERIFIED else now + SETTLE_S,
                status=status,
                empty_days=_known_days(raw.get("empty_days")),
                different_days=_known_days(raw.get("different_days")),
            )
