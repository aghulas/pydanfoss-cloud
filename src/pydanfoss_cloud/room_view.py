"""Read-only room and heat-demand views for the room coordinator (``docs/z2m-parity.md``).

Section numbers (§) in this module: the design, ``docs/z2m-cloud-parity.md`` of ``ha-danfoss-ally``
at the 2027.1.2 tag.

Pure functions, no MQTT / Home Assistant / network. Build, from the members' **reported** state and
the coordinator's store, exactly the objects published on ``<base>/bridge/rooms`` and
``<base>/bridge/heat_demand``.

The one model of §5: the coordinator keeps a desired state per room, derives per-head writes from it
(later stages), and publishes **what the heads report, never what it asked**. So ``temperature``,
``setpoint``, ``heating`` … are aggregated from the devices; ``desired`` is echoed from the store;
``drift`` lists the heads whose reported value differs from the desired one.
"""

from __future__ import annotations

import time
from collections.abc import Mapping, Sequence
from datetime import datetime
from typing import Any

from .decode import DanfossDevice
from .room_store import CoordinatorHoliday, CoordinatorRoom, normalize_address
from .rooms import Room, aggregate_room

# Desired key -> DanfossDevice attribute that carries the head's REPORTED value for it.
_SIMPLE_DRIFT_ATTRS: dict[str, str] = {
    "setpoint": "setpoint",
    "max_setpoint": "max_setpoint",
    "min_setpoint": "min_setpoint",
    "child_lock": "child_lock",
    "window_detection": "window_detection",
    "exercise_day": "exercise_day",
    "exercise_time": "exercise_time",
}

# Heat-demand message validity: a consumer treats an older (or missing) message as "unknown"
# and applies its own safe default (§5.7).
DEFAULT_HEAT_DEMAND_VALID_S = 900

_DAY_KEYS_MON_FIRST: tuple[str, ...] = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")


def _hhmm_to_sec(hhmm: str) -> int | None:
    parts = hhmm.strip().split(":")
    if len(parts) != 2 or not parts[0].isdigit() or not parts[1].isdigit():
        return None
    hh, mm = int(parts[0]), int(parts[1])
    if not (0 <= hh <= 24 and 0 <= mm <= 59):
        return None
    return hh * 3600 + mm * 60


def expected_scheduled_setpoint(
    room: CoordinatorRoom, *, now: datetime | None = None
) -> float | None:
    """Active comfort/setback target for a ``schedule`` room from ``room.schedule``, or ``None``."""
    if not room.desired or "setpoint" in room.desired:
        return None
    if str(room.desired.get("mode") or "").strip().lower() != "schedule":
        return None
    if not isinstance(room.schedule, Mapping):
        return None
    days = room.schedule.get("days")
    if not isinstance(days, Mapping) or not days:
        return None
    comfort = room.desired.get("comfort", room.schedule.get("comfort"))
    setback = room.desired.get("setback", room.schedule.get("setback"))
    if (
        isinstance(comfort, bool)
        or isinstance(setback, bool)
        or not isinstance(comfort, (int, float))
        or not isinstance(setback, (int, float))
    ):
        return None

    current = now or datetime.now().astimezone()
    day_key = _DAY_KEYS_MON_FIRST[current.weekday()]
    cur_hhmm = f"{current.hour:02d}:{current.minute:02d}"
    windows = days.get(day_key)
    if isinstance(windows, Sequence):
        for win in windows:
            if not isinstance(win, Mapping):
                continue
            start = str(win.get("start") or "")
            end = str(win.get("end") or "")
            if start and end and start <= cur_hhmm < end:
                return float(comfort)
    return float(setback)


def within_schedule_transition_grace(
    room: CoordinatorRoom, *, now: datetime | None = None, grace_s: float = 180.0
) -> bool:
    """True when ``now`` is within ``grace_s`` after a scheduled transition of today's day."""
    if not isinstance(room.schedule, Mapping):
        return False
    days = room.schedule.get("days")
    if not isinstance(days, Mapping) or not days:
        return False
    current = now or datetime.now().astimezone()
    day_key = _DAY_KEYS_MON_FIRST[current.weekday()]
    windows = days.get(day_key)
    if not isinstance(windows, Sequence):
        return False
    cur_sec = current.hour * 3600 + current.minute * 60 + current.second
    for win in windows:
        if not isinstance(win, Mapping):
            continue
        for bound in (str(win.get("start") or ""), str(win.get("end") or "")):
            bound_sec = _hhmm_to_sec(bound)
            if bound_sec is not None and 0 <= (cur_sec - bound_sec) < grace_s:
                return True
    return False


def _values_differ(desired: Any, reported: Any) -> bool:
    if reported is None:
        return False  # not reported yet -> not counted as drift
    if (
        isinstance(desired, (int, float))
        and not isinstance(desired, bool)
        and isinstance(reported, (int, float))
        and not isinstance(reported, bool)
    ):
        return abs(float(desired) - float(reported)) > 0.1
    return desired != reported


def member_drift_keys(
    room: CoordinatorRoom, dev: DanfossDevice, *, now: datetime | None = None
) -> list[str]:
    """Return the desired keys for which ``dev``'s reported state differs from ``room.desired``."""
    if not room.desired:
        return []
    drifting: list[str] = []
    for key, attr in _SIMPLE_DRIFT_ATTRS.items():
        if key in room.desired and _values_differ(room.desired[key], getattr(dev, attr, None)):
            drifting.append(key)

    desired_mode = room.desired.get("mode")
    if isinstance(desired_mode, str) and desired_mode:
        norm_mode = desired_mode.strip().lower()
        if dev.schedule_active is not None:
            want_schedule = norm_mode == "schedule"
            if dev.schedule_active is not want_schedule:
                drifting.append("mode")
        elif dev.mode is not None and dev.mode.strip().lower() != norm_mode:
            drifting.append("mode")

    if "setpoint" not in room.desired:
        sched_sp = expected_scheduled_setpoint(room, now=now)
        if sched_sp is not None and _values_differ(sched_sp, dev.setpoint):
            drifting.append("scheduled_setpoint")

    if (
        "preheat" in room.desired
        and str(room.desired.get("mode") or "schedule").strip().lower() == "schedule"
        and dev.preheat is not None
        and bool(room.desired["preheat"]) is not bool(dev.preheat)
    ):
        drifting.append("preheat")

    return drifting


def _drift_members(
    room: CoordinatorRoom, members: list[DanfossDevice], *, now: datetime | None = None
) -> list[str]:
    """Member addresses whose reported state differs from ``room.desired`` (empty if no desired)."""
    if not room.desired:
        return []
    by_norm = {normalize_address(d.id): d for d in members}
    drifting: list[str] = []
    for addr in room.members:
        dev = by_norm.get(normalize_address(addr))
        if dev is not None and member_drift_keys(room, dev, now=now):
            drifting.append(addr)
    return drifting


def window_blind_heads(room: CoordinatorRoom, members: Sequence[DanfossDevice]) -> list[str]:
    """Member addresses that may not react to an open window: those in covered-radiator mode.

    Danfoss disables the head's own window detection in that mode (AU417130778872, "Covered
    Radiator Mode"). Such a head is also reported to ignore ``window_open_external``; that part is
    not tried on our hardware. Only a head reporting ``radiator_covered`` true is listed, from its
    last report, online or not: unknown is not covered.
    """
    covered = {normalize_address(d.id) for d in members if d.radiator_covered is True}
    return [addr for addr in room.members if normalize_address(addr) in covered]


def build_room_view(
    room: CoordinatorRoom,
    members: list[DanfossDevice],
    sensor: DanfossDevice | None = None,
    *,
    reconcile_blocked: Sequence[str] = (),
    now: datetime | None = None,
    drift_room: CoordinatorRoom | None = None,
) -> dict[str, Any]:
    """Build one ``bridge/rooms`` object for a room from its reported members (+ optional sensor).

    Shape matches what ``danfoss2mqtt`` already publishes (``group_id``, ``name``, ``home_id``,
    ``members``, ``temperature``, ``humidity``, ``setpoint``, ``setpoints``, ``mode``, ``heating``,
    ``schedule``) plus ``home_name``, ``desired`` and ``drift`` (§5.1),
    and ``window_blind_heads`` (:func:`window_blind_heads`). ``drift_room``: the
    room to compare the heads with instead of ``room`` (a held room, ``docs/room-hold.md``).
    """
    agg = aggregate_room(
        Room(
            group_id=room.room_id,
            name=room.name,
            pid=None,
            home_gid=room.home_id or "",
            members=room.members,
        ),
        members,
    )

    # Room temperature/humidity: the 014G2480 sensor when it is linked and reporting, else the
    # mean of the heads (ha-danfoss-ally docs/architecture/companion-contract.md §3).
    temperature = agg.temperature
    humidity: float | None = None
    if sensor is not None and sensor.online:
        if sensor.temperature is not None:
            temperature = sensor.temperature
        humidity = sensor.humidity

    return {
        "group_id": room.room_id,
        "name": room.name,
        "prefix": room.prefix,
        "home_id": room.home_id,
        "home_name": room.home_name,
        "members": list(room.members),
        "sensor": room.sensor,
        "head_count": agg.head_count,
        "online": agg.online,
        "temperature": temperature,
        "humidity": humidity,
        "setpoint": agg.setpoint,
        "setpoints": dict(agg.setpoints),
        "mode": agg.mode,
        "heating": agg.heating,
        "min_setpoint": agg.min_setpoint,
        "max_setpoint": agg.max_setpoint,
        "schedule": room.schedule,
        "desired": dict(room.desired),
        "drift": _drift_members(drift_room or room, members, now=now),
        "reconcile_blocked": list(reconcile_blocked),
        "window_blind_heads": window_blind_heads(room, members),
    }


def build_holidays_view(
    holidays: Sequence[CoordinatorHoliday],
    *,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Serialize coordinator holidays into the retained ``bridge/holidays`` dict shape."""
    current = now or datetime.now().astimezone()
    out: dict[str, Any] = {}
    for hol in holidays:
        scheduled = False
        try:
            start_dt = datetime.fromisoformat(hol.start)
            end_dt = datetime.fromisoformat(hol.end)
            if start_dt.tzinfo is None and current.tzinfo is not None:
                start_dt = start_dt.replace(tzinfo=current.tzinfo)
            if end_dt.tzinfo is None and current.tzinfo is not None:
                end_dt = end_dt.replace(tzinfo=current.tzinfo)
            scheduled = current < end_dt and not hol.active and current < start_dt
        except ValueError:
            scheduled = False
        out[hol.holiday_id] = {
            "name": hol.name,
            "active": hol.active,
            "scheduled": scheduled,
            # Rooms the holiday was actually applied to (``saved_modes``): compare with
            # ``detail.rooms`` to see which armed rooms still have to join it.
            "applied_rooms": sorted(hol.saved_modes),
            "detail": {
                "start": hol.start,
                "end": hol.end,
                "temperature": hol.temperature,
                "rooms": list(hol.room_ids),
            },
        }
    return out


# ``reason`` of a ``rooms_discounted`` entry: the only one today.
DISCOUNT_ADAPTATION = "adaptation_run"


def _room_calls_for_heat(members: list[DanfossDevice]) -> tuple[bool, float, int]:
    """Whether a room calls for heat, its highest valve opening, and how many heads are discounted.

    From online members. A head is discounted when it would call but only runs its adaptation
    (``DanfossDevice.adaptation_only``). The valve opening stays the measured one.
    """
    calling = False
    discounted = 0
    max_valve = 0.0
    for dev in members:
        if not dev.online:
            continue
        if dev.heat_request or dev.heating:
            if dev.adaptation_only:
                discounted += 1
            else:
                calling = True
        if dev.valve_opening is not None:
            max_valve = max(max_valve, float(dev.valve_opening))
    return calling, max_valve, discounted


def build_heat_demand(
    room_members: Mapping[str, list[DanfossDevice]],
    room_names: Mapping[str, str] | None = None,
    *,
    valid_for_s: int = DEFAULT_HEAT_DEMAND_VALID_S,
    now: float | None = None,
) -> dict[str, Any]:
    """Aggregate per-room heat demand into the ``bridge/heat_demand`` object (§5.7).

    ``room_members`` maps room_id -> its reported member devices. A room calls for heat when any
    online member reports ``heat_required`` or an open valve, unless that member only runs its
    adaptation, or has just ended it (``DanfossDevice.adaptation_only``). ``rooms_discounted`` lists
    the rooms holding such members, with their number and the reason; a room is in both lists when
    another of its members really calls. ``max_valve`` is the measured opening, discounted heads
    included. The message carries a timestamp and a validity window so a consumer can treat a stale
    or missing message as "unknown".
    """
    names = room_names or {}
    rooms_calling: list[dict[str, Any]] = []
    rooms_discounted: list[dict[str, Any]] = []
    overall_max = 0.0
    for room_id, members in room_members.items():
        calling, max_valve, discounted = _room_calls_for_heat(members)
        overall_max = max(overall_max, max_valve)
        if calling:
            rooms_calling.append(
                {"group_id": room_id, "name": names.get(room_id, room_id), "valve": max_valve}
            )
        if discounted:
            rooms_discounted.append(
                {
                    "group_id": room_id,
                    "name": names.get(room_id, room_id),
                    "heads": discounted,
                    "reason": DISCOUNT_ADAPTATION,
                }
            )
    return {
        "calling": bool(rooms_calling),
        "rooms_calling": rooms_calling,
        "rooms_discounted": rooms_discounted,
        "max_valve": overall_max,
        "ts": int(now if now is not None else time.time()),
        "valid_for_s": valid_for_s,
    }
