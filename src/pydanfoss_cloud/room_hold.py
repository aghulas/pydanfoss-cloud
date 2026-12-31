"""Bounded room holds: per-head state machine (``docs/room-hold.md``).

Pure logic with injected clocks: no MQTT, no thread, no disk. The coordinator stores the
:class:`~pydanfoss_cloud.room_store.RoomHold` records this module returns **before** it publishes
the writes, so a return is owed on disk before any head can carry the held value.

A pose may fail; a return is never given up. ``room.desired`` is never the held value: it stays what
must apply underneath, and a return simply brings each head back to it.
"""

from __future__ import annotations

import json
import zlib
from collections.abc import Mapping
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Any, TypeVar

from .decode import DanfossDevice
from .room_store import CoordinatorRoom, RoomHold, RoomTransition, normalize_address
from .room_view import expected_scheduled_setpoint, within_schedule_transition_grace
from .write_job import (
    ScheduleWriteValidationError,
    build_z2m_schedule_payloads,
    parse_iso_datetime,
)

DEFAULT_HOLD_MAX_DURATION_S = 43200.0  # 12 h
HOLD_HEADS_PER_PASS = 4
HOLD_POSE_ATTEMPTS = 3
HOLD_RETRY_DELAYS_S = (60.0, 120.0, 300.0, 900.0)  # the last one repeats
HOLD_VERIFY_MIN_S = 5.0
HOLD_VERIFY_RETRY_S = 300.0
HOLD_OVERDUE_S = 900.0
HOLD_KEEP_CLOSED = timedelta(days=7)
CLOCK_TOLERANCE = timedelta(minutes=5)
# After this many returns, a head on its schedule with another setpoint is somebody's choice.
HOLD_SETPOINT_ATTEMPTS = 3
_MATCH_C = 0.1

# Keys of ``desired`` a hold overrides on the heads (``preheat`` is a programming mode).
HELD_KEYS = frozenset({"mode", "setpoint", "comfort", "setback", "pause_setpoint", "preheat"})


def without_held_keys(room: CoordinatorRoom) -> CoordinatorRoom:
    """``room`` as drift checks must see it while a hold is open."""
    return replace(room, desired={k: v for k, v in room.desired.items() if k not in HELD_KEYS})


_H = TypeVar("_H", RoomHold, RoomTransition)


def return_target(room: CoordinatorRoom) -> str:
    """What the room must go back to, as a comparable text stored with the hold."""
    mode = str(room.desired.get("mode") or "schedule").strip().lower()
    if mode == "schedule":
        return "schedule+preheat" if room.desired.get("preheat") else "schedule"
    return f"{mode}@{room.desired.get('setpoint')}"


def transition_target(room: CoordinatorRoom) -> str:
    """Like :func:`return_target`, plus what a request can change while heads are still owed."""
    if str(room.desired.get("mode") or "schedule").strip().lower() != "schedule":
        return return_target(room)
    week = zlib.crc32(json.dumps(room.schedule, sort_keys=True, default=str).encode())
    return f"{return_target(room)}@{room.desired.get('setpoint')}#{week:08x}"


@dataclass
class HeadWrite:
    """One action on a head: ``/set`` payloads in order, or a ``/get`` when ``read`` is set."""

    dev: DanfossDevice
    payloads: list[dict[str, Any]]
    read: bool = False
    check: bool = False  # a read of its own, not the proof of a write: limited per pass too


@dataclass
class _HeadRun:
    """Progress of one head, in memory only: a restart starts its current phase again."""

    since: float
    attempts: int = 0
    next_at: float = 0.0
    sent_at: float | None = None
    sent_seq: int | None = None
    get_at: float | None = None
    get_seq: int | None = None


class HoldTracker:
    """Decides the writes of every open hold. The caller holds the coordinator lock."""

    def __init__(self, *, keeps_schedule: bool) -> None:
        self._keeps_schedule = keeps_schedule
        self._runs: dict[tuple[str, str], _HeadRun] = {}
        # (hold, state) -> monotonic time it was first seen in that state by this process.
        self._first_seen: dict[tuple[str, str], float] = {}

    # --- events --------------------------------------------------------------------------------

    def restart_heads(self, hold_id: str) -> None:
        """Forget the progress of a hold: its heads start their current phase again."""
        for key in [k for k in self._runs if k[0] == hold_id]:
            self._runs.pop(key)

    def forget(self, hold_id: str) -> None:
        self.restart_heads(hold_id)
        for state in ("active", "returning"):
            self._first_seen.pop((hold_id, state), None)

    def link_restored(self) -> None:
        """The broker came back: writes may be lost and retained states may be replayed."""
        self._runs.clear()

    def head_back(self, addr: str, now: float) -> None:
        """A head came back online: try it now, unless it was written less than a minute ago."""
        for (_hold_id, head), run in self._runs.items():
            if head == addr and (
                run.sent_at is None or now - run.sent_at >= HOLD_RETRY_DELAYS_S[0]
            ):
                run.next_at = now

    # --- end of a hold -------------------------------------------------------------------------

    def end_reason(self, hold: RoomHold, *, now: float, wall: datetime, enabled: bool) -> str:
        """Why an active hold must end now, or an empty text."""
        first = self._first_seen.setdefault((hold.hold_id, "active"), now)
        start = parse_iso_datetime(hold.start, default_tz=wall.tzinfo)
        end = parse_iso_datetime(hold.end, default_tz=wall.tzinfo)
        if wall >= end:
            return "end"
        # The system clock went back: never hold longer than what was asked.
        if now - first >= (end - start).total_seconds() or start - wall > CLOCK_TOLERANCE:
            return "clock"
        return "" if enabled else "holds_disabled"

    def is_overdue(self, hold: RoomHold, *, now: float, wall: datetime) -> bool:
        """A return that should be over by now, whatever the system clock did."""
        if hold.state != "returning":
            return False
        first = self._first_seen.setdefault((hold.hold_id, "returning"), now)
        since = parse_iso_datetime(hold.returning_since or hold.end, default_tz=wall.tzinfo)
        return max(now - first, (wall - since).total_seconds()) > HOLD_OVERDUE_S

    def note_report(
        self, hold: RoomHold, addr: str, dev: DanfossDevice, seq: int
    ) -> RoomHold | None:
        """The hold updated by a report that shows the held value, or ``None``.

        Seen as it arrives: a dial turned just after must not look like a pose that failed.
        """
        run = self._runs.get((hold.hold_id, addr))
        if (
            hold.state != "active"
            or hold.heads.get(addr) != "pose"
            or run is None
            or run.sent_seq is None
            or seq <= run.sent_seq
            or not dev.online
            or not _holds(dev, hold)
        ):
            return None
        return replace(hold, heads={**hold.heads, addr: "held"})

    def note_request_write(self, hold_id: str, addr: str, seq: int, now: float) -> None:
        """The job of a request wrote this head: that is its first write, to be proved like ours."""
        self._runs[hold_id, addr] = _HeadRun(
            since=now,
            attempts=1,
            next_at=now + HOLD_RETRY_DELAYS_S[0],
            sent_at=now,
            sent_seq=seq,
        )

    def note_transition_report(
        self,
        transition: RoomTransition,
        room: CoordinatorRoom,
        addr: str,
        dev: DanfossDevice,
        seq: int,
        wall: datetime,
    ) -> None:
        """Judge a report as it arrives, whatever comes before the next pass.

        One that does not match after the read: ask again. Requests stay allowed meanwhile, and
        Zigbee2MQTT may show a write of theirs that was lost.
        """
        run = self._runs.get((transition.hold_id, addr))
        if run is None or run.get_seq is None or seq <= run.get_seq:
            return
        checked = transition.heads.get(addr) == "check"
        if not (
            _on_programme(dev, room)
            if checked
            else self._returned(transition, room, dev, run, wall)
        ):
            run.get_seq = run.get_at = None

    # --- one pass over a hold ------------------------------------------------------------------

    def evaluate(
        self,
        hold: _H,
        room: CoordinatorRoom,
        fleet: Mapping[str, DanfossDevice],
        seqs: Mapping[str, int],
        *,
        now: float,
        wall: datetime,
        budget: int,
        checks: int = 0,
    ) -> tuple[_H, list[HeadWrite]]:
        """Follow the heads of ``hold``; write at most ``budget`` of them, first read ``checks``."""
        heads = dict(hold.heads)
        target = hold.target
        if isinstance(hold, RoomTransition):
            if target != transition_target(room):
                # A later request: the heads still owed get that instead. The others are done, and
                # the request itself writes them.
                target = transition_target(room)
                heads = hold.retarget(target).heads
                self.restart_heads(hold.hold_id)
        elif hold.state == "returning" and target != return_target(room):
            # A holiday or a request changed what must apply: every head is owed the new state.
            target = return_target(room)
            heads = dict.fromkeys(heads, "owed")
            self.restart_heads(hold.hold_id)

        writes: list[HeadWrite] = []
        for addr, phase in list(heads.items()):
            if phase == "check":
                heads[addr], read = self._check(
                    hold.hold_id, room, addr, fleet, seqs, now, may_read=checks > 0
                )
                if read:
                    writes.append(HeadWrite(fleet[addr], [], read=True, check=True))
                    checks -= 1
                phase = heads[addr]
            if phase not in ("pose", "owed"):
                continue
            run = self._runs.setdefault((hold.hold_id, addr), _HeadRun(since=now, next_at=now))
            dev = fleet.get(addr)
            if dev is None:
                continue
            returning = phase == "owed"
            matches = self._returned(hold, room, dev, run, wall) if returning else _holds(dev, hold)
            seq = seqs.get(addr, 0)
            # An offline head proves nothing: its state is only what Zigbee2MQTT remembers.
            if dev.online and run.sent_seq is not None and seq > run.sent_seq and matches:
                if not returning:
                    heads[addr] = "held"
                    continue
                done, read = self._verify(run, seq, now)
                if done:
                    heads[addr] = "returned"
                elif read:
                    writes.append(HeadWrite(dev, [], read=True))
                continue
            if run.get_seq is not None and seq > run.get_seq:
                run.get_seq = run.get_at = None  # the read contradicts the write: start again

            if not returning and run.attempts >= HOLD_POSE_ATTEMPTS and now >= run.next_at:
                heads[addr] = "failed"
                continue
            if budget <= 0 or now < run.next_at:
                continue
            if not dev.online and now - (run.sent_at or run.since) < HOLD_RETRY_DELAYS_S[-1]:
                continue  # still tried now and then: the reported availability can be wrong
            payloads = (
                self._return_payloads(hold, room, wall)
                if returning
                else [
                    {
                        "occupied_heating_setpoint_scheduled": hold.setpoint,
                        "programming_operation_mode": "setpoint",
                    }
                ]
            )
            writes.append(HeadWrite(dev, payloads))
            budget -= 1
            run.next_at = now + HOLD_RETRY_DELAYS_S[min(run.attempts, len(HOLD_RETRY_DELAYS_S) - 1)]
            run.attempts += 1
            run.sent_at = now
            run.sent_seq = seq
            run.get_seq = run.get_at = None

        if heads == hold.heads and target == hold.target:
            return hold, writes
        return replace(hold, heads=heads, target=target), writes

    def _check(
        self,
        hold_id: str,
        room: CoordinatorRoom,
        addr: str,
        fleet: Mapping[str, DanfossDevice],
        seqs: Mapping[str, int],
        now: float,
        *,
        may_read: bool,
    ) -> tuple[str, bool]:
        """A head that should already be on its schedule: ``(phase, ask for a read)``.

        Read before anything is written, so a dial turned since is kept. Owed when it shows another
        mode, or once it has been offline or without a known mode for too long. One that looks right
        but does not answer is asked again, without limit: nothing says that it needs a write.
        """
        run = self._runs.setdefault((hold_id, addr), _HeadRun(since=now, next_at=now))
        dev = fleet.get(addr)
        online = dev is not None and dev.online
        if dev is not None and online and dev.schedule_active is not None:
            if _on_programme(dev, room):
                run.since = now  # the time offline or unknown counts from here
                if run.get_at is None and not may_read:
                    return "check", False
                done, read = self._verify(run, seqs.get(addr, 0), now)
                return ("returned" if done else "check"), read
        elif now - run.since < HOLD_RETRY_DELAYS_S[-1]:
            if not online or not may_read:
                return "check", False
            if run.get_at is not None and now - run.get_at < HOLD_VERIFY_RETRY_S:
                return "check", False
            run.get_seq, run.get_at = seqs.get(addr, 0), now
            return "check", True
        self._runs.pop((hold_id, addr))
        return "owed", False

    @staticmethod
    def _verify(run: _HeadRun, seq: int, now: float) -> tuple[bool, bool]:
        """After a matching report: ``(proved, ask for a read)``."""
        if run.get_seq is None or run.get_at is None:
            run.get_seq, run.get_at = seq, now
            return False, True
        if seq > run.get_seq and now - run.get_at >= HOLD_VERIFY_MIN_S:
            return True, False
        if now - run.get_at >= HOLD_VERIFY_RETRY_S:
            run.get_at = now
            return False, True
        return False, False

    @staticmethod
    def _returned(
        hold: RoomHold,
        room: CoordinatorRoom,
        dev: DanfossDevice,
        run: _HeadRun,
        wall: datetime,
    ) -> bool:
        if not return_target(room).startswith("schedule"):
            wanted = room.desired.get("setpoint")
            return dev.schedule_active is False and (
                not isinstance(wanted, (int, float))
                or _close(dev.setpoint, float(wanted))
                or _close(dev.setpoint, _within_limits(dev, float(wanted)))
            )
        if dev.schedule_active is not True:
            return False
        if dev.preheat is not None and dev.preheat is not bool(room.desired.get("preheat")):
            return False
        expected = _expected(hold, room, wall)
        return (
            expected is None
            or _close(dev.setpoint, expected)
            or (
                run.attempts >= HOLD_SETPOINT_ATTEMPTS
                and dev.setpoint is not None
                and not _close(dev.setpoint, hold.setpoint)  # ours, nobody's choice
                and not within_schedule_transition_grace(room, now=wall)
            )
        )

    def _return_payloads(
        self, hold: RoomHold, room: CoordinatorRoom, wall: datetime
    ) -> list[dict[str, Any]]:
        if not return_target(room).startswith("schedule"):
            out: dict[str, Any] = {}
            wanted = room.desired.get("setpoint")
            if isinstance(wanted, (int, float)):
                out["occupied_heating_setpoint_scheduled"] = float(wanted)
            return [{**out, "programming_operation_mode": "setpoint"}]

        payloads: list[dict[str, Any]] = []
        sched = room.schedule or {}
        days = sched.get("days")
        if not self._keeps_schedule and isinstance(days, Mapping):
            try:
                comfort = float(sched.get("comfort") or room.desired.get("comfort") or "")
                setback = float(sched.get("setback") or room.desired.get("setback") or "")
                payloads = build_z2m_schedule_payloads(days, comfort, setback)[1]
            except (TypeError, ValueError, ScheduleWriteValidationError):
                payloads = []  # the return itself must leave all the same
        last: dict[str, Any] = {}
        expected = _expected(hold, room, wall)
        if expected is not None:
            last["occupied_heating_setpoint_scheduled"] = expected
        last["programming_operation_mode"] = (
            "schedule_with_preheat" if room.desired.get("preheat") else "schedule"
        )
        return [*payloads, last]


def _close(reported: float | None, wanted: float) -> bool:
    return reported is not None and abs(reported - wanted) <= _MATCH_C


def _holds(dev: DanfossDevice, hold: RoomHold) -> bool:
    return dev.schedule_active is False and _close(dev.setpoint, hold.setpoint)


def _on_programme(dev: DanfossDevice, room: CoordinatorRoom) -> bool:
    """On its schedule, whatever its setpoint: somebody may have turned the dial."""
    return dev.schedule_active is True and dev.preheat in (
        None,
        bool(room.desired.get("preheat")),
    )


def _within_limits(dev: DanfossDevice, wanted: float) -> float:
    """What a head can hold of ``wanted``: it never leaves its own limits."""
    if dev.min_setpoint is not None:
        wanted = max(wanted, dev.min_setpoint)
    if dev.max_setpoint is not None:
        wanted = min(wanted, dev.max_setpoint)
    return wanted


def _expected(hold: RoomHold, room: CoordinatorRoom, wall: datetime) -> float | None:
    """The setpoint a head on its schedule must show now."""
    if isinstance(hold, RoomTransition):
        # ``set-setpoint`` stays allowed: asked since the holiday, it is what the room must show.
        asked = room.desired.get("setpoint")
        if isinstance(asked, (int, float)):
            return float(asked)
    return _scheduled(room, wall)


def _scheduled(room: CoordinatorRoom, wall: datetime) -> float | None:
    """The setpoint of the schedule now, even with an earlier ``set-setpoint`` still stored."""
    desired = {"mode": "schedule", **{k: v for k, v in room.desired.items() if k != "setpoint"}}
    return expected_scheduled_setpoint(replace(room, desired=desired), now=wall)


def is_expired(hold: RoomHold, wall: datetime) -> bool:
    """A closed hold whose id no longer needs to be remembered."""
    if hold.state != "closed" or not hold.closed_at:
        return False
    closed = parse_iso_datetime(hold.closed_at, default_tz=wall.tzinfo)
    end = parse_iso_datetime(hold.end, default_tz=wall.tzinfo)
    return wall > max(closed, end) + HOLD_KEEP_CLOSED


def build_hold_view(
    hold: RoomHold,
    fleet: Mapping[str, DanfossDevice],
    *,
    blocked: str | None,
    overdue: bool,
) -> dict[str, Any]:
    """One entry of the retained ``bridge/holds``."""
    heads = []
    for addr in hold.members:
        dev = fleet.get(normalize_address(addr))
        heads.append(
            {
                "address": addr,
                "state": hold.heads.get(normalize_address(addr)),
                "online": dev is not None and dev.online,
                "setpoint": dev.setpoint if dev is not None else None,
                "schedule_active": dev.schedule_active if dev is not None else None,
            }
        )
    open_ = hold.state != "closed"
    return {
        "room_id": hold.room_id,
        "setpoint": hold.setpoint,
        "start": hold.start,
        "end": hold.end,
        "state": hold.state,
        "reason": hold.reason or None,
        "returning_since": hold.returning_since,
        "closed_at": hold.closed_at,
        "overdue": overdue,
        "blocked": blocked if open_ else None,
        # The live values of a closed hold say nothing about it any more.
        "heads": heads
        if open_
        else [{"address": h["address"], "state": h["state"]} for h in heads],
    }


def return_first(hold: RoomHold) -> tuple[bool, str]:
    """Sort key: returns before poses, the oldest first."""
    return hold.state != "returning", hold.returning_since or hold.start
