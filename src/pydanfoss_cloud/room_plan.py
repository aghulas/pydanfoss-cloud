"""Room plans for ``room/apply-plan``: parse, validate and diff (pure, no MQTT, no head).

A plan describes one room as it should end up after a migration (ha-danfoss-ally
``docs/migration-z2m-procedure.md`` §2 phase 0): members, sensor, weekly schedule, comfort and
setback, preheat, room settings and an optional holiday. The coordinator validates the whole plan
here **before** any write, compares it with the stored room, and applies only the steps that
differ, in a fixed order: room (store), schedule, settings, holiday.

This module never touches the store or a head: :func:`parse_plan` reads, :func:`diff_plan`
compares. The coordinator owns the writes.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import tzinfo
from typing import Any

from .decode import DanfossDevice
from .room_store import (
    CoordinatorHoliday,
    CoordinatorRoom,
    RoomStore,
    RoomStoreError,
    normalize_address,
)
from .write_job import (
    ROOM_SETTING_KEYS,
    HolidayValidationError,
    ScheduleWriteValidationError,
    SetpointValidationError,
    SettingsValidationError,
    build_z2m_schedule_payloads,
    parse_iso_datetime,
    validate_holiday,
    validate_room_settings,
    validate_setpoint,
    validate_step_setpoint,
)

STEP_ROOM = "room"
STEP_SCHEDULE = "schedule"
STEP_SETTINGS = "settings"
STEP_HOLIDAY = "holiday"
STEP_ORDER = (STEP_ROOM, STEP_SCHEDULE, STEP_SETTINGS, STEP_HOLIDAY)

# Settings sent by the settings step. ``preheat`` is a programming mode: it travels with the
# schedule step so a head is never switched to its factory schedule.
_SETTINGS_STEP_KEYS = ROOM_SETTING_KEYS - {"preheat"}
_PLAN_KEYS = frozenset(
    {
        "room_id",
        "name",
        "members",
        "sensor",
        "schedule",
        "comfort",
        "setback",
        "preheat",
        "settings",
        "per_head",
        "holiday",
        "prefix",
        "home_id",
    }
)


class PlanError(ValueError):
    """A plan refused before anything is stored or sent."""


@dataclass(frozen=True)
class RoomPlan:
    room_id: str
    name: str
    members: tuple[str, ...]
    sensor: str | None
    prefix: str
    home_id: str | None = None
    # Canonical 7-day mapping as ``build_z2m_schedule_payloads`` returns it, or None (no schedule).
    days: dict[str, list[dict[str, str]]] | None = None
    day_payloads: list[dict[str, Any]] = field(default_factory=list)
    comfort: float | None = None
    setback: float | None = None
    preheat: bool | None = None
    settings: dict[str, Any] = field(default_factory=dict)
    holiday: dict[str, Any] | None = None


@dataclass
class PlanStep:
    name: str
    needed: bool
    changes: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {"step": self.name, "needed": self.needed, "changes": self.changes}


def _address(raw: Any, label: str) -> str:
    """A member or sensor: ``"0x…"`` or ``{"ieee": "0x…"}`` (the plan file's head entry)."""
    if isinstance(raw, Mapping):
        raw = raw.get("ieee") or raw.get("ieee_address")
    addr = str(raw or "").strip()
    if not addr:
        raise PlanError(f"{label} needs an IEEE address")
    return addr


def _schedule_days(raw: Any) -> Mapping[str, Any]:
    """``{days: [mon, …], start, end}`` (plan file) or ``{days: {mon: [{start, end}]}}``."""
    if not isinstance(raw, Mapping):
        raise PlanError("schedule must be an object")
    days = raw.get("days")
    if isinstance(days, Mapping):
        return days
    if isinstance(days, list) and days:
        start, end = raw.get("start"), raw.get("end")
        if not isinstance(start, str) or not isinstance(end, str):
            raise PlanError("schedule needs start and end as 'HH:MM' with a list of days")
        return {str(d): [{"start": start, "end": end}] for d in days}
    raise PlanError("schedule.days must be a non-empty list of days or a mapping of day slots")


def parse_plan(
    raw: Any,
    *,
    store: RoomStore,
    present_of: Callable[[tuple[str, ...]], Sequence[DanfossDevice]],
    default_settings: Mapping[str, Any],
    default_prefix: str,
    default_tz: tzinfo | None,
) -> RoomPlan:
    """Validate a whole plan; raise :class:`PlanError` before anything is written.

    ``present_of`` returns the plan's members as the bridge reports them (bounds checks of
    comfort, setback and settings); ``default_settings`` is the site template, under the plan's
    own ``settings`` (a plan lists only what differs from the site).
    """
    if not isinstance(raw, Mapping):
        raise PlanError("plan must be an object")
    unknown = sorted(set(raw) - _PLAN_KEYS)
    if unknown:
        raise PlanError(f"unsupported plan key(s): {', '.join(unknown)}")
    if raw.get("per_head"):
        keys: set[str] = set()
        per_head = raw["per_head"]
        if isinstance(per_head, Mapping):
            for extras in per_head.values():
                if isinstance(extras, Mapping):
                    keys.update(str(k) for k in extras)
        raise PlanError(
            "per_head extras are not supported yet "
            f"({', '.join(sorted(keys)) or 'per_head'}): exercise and orientation keys need a "
            "decoded, confirmed Zigbee2MQTT encoding first; nothing was applied"
        )

    room_id = str(raw.get("room_id") or "").strip()
    name = str(raw.get("name") or "").strip()
    if not room_id or not name:
        raise PlanError("a plan needs room_id and name")
    raw_members = raw.get("members")
    if not isinstance(raw_members, list) or not raw_members:
        raise PlanError("members must be a non-empty list")
    members = tuple(_address(m, "a member") for m in raw_members)
    if len({normalize_address(m) for m in members}) != len(members):
        raise PlanError("members are listed twice")
    sensor = _address(raw["sensor"], "the sensor") if raw.get("sensor") else None
    try:
        store.check_members_free(members, owner=room_id)
    except RoomStoreError as err:
        raise PlanError(str(err)) from err

    present = present_of(members)
    existing = _get(store, room_id)
    prefix = existing.prefix if existing else str(raw.get("prefix") or default_prefix)

    # Schedule, comfort, setback, preheat.
    days: dict[str, list[dict[str, str]]] | None = None
    payloads: list[dict[str, Any]] = []
    comfort = setback = None
    try:
        if raw.get("comfort") is not None:
            comfort = _setpoint(raw["comfort"], present, "comfort")
        if raw.get("setback") is not None:
            setback = _setpoint(raw["setback"], present, "setback")
        if raw.get("schedule") is not None:
            if comfort is None or setback is None:
                raise PlanError("a schedule needs comfort and setback")
            days, payloads = build_z2m_schedule_payloads(
                _schedule_days(raw["schedule"]), comfort, setback
            )
    except (SetpointValidationError, ScheduleWriteValidationError) as err:
        raise PlanError(f"invalid schedule: {err}") from err
    if (comfort is not None or setback is not None) and days is None:
        raise PlanError("comfort and setback need a schedule")

    raw_settings = raw.get("settings") or {}
    if not isinstance(raw_settings, Mapping):
        raise PlanError("settings must be an object")
    merged = {**default_settings, **raw_settings}
    template_preheat = merged.pop("preheat", None)
    preheat = raw["preheat"] if raw.get("preheat") is not None else template_preheat
    if preheat is not None and not isinstance(preheat, bool):
        raise PlanError("preheat must be a boolean")
    settings: dict[str, Any] = {}
    if merged:
        try:
            settings = validate_room_settings(merged, present)
        except SettingsValidationError as err:
            raise PlanError(f"invalid settings: {err}") from err

    holiday = _holiday(raw.get("holiday"), store, room_id, default_tz)

    return RoomPlan(
        room_id=room_id,
        name=name,
        members=members,
        sensor=sensor,
        prefix=prefix,
        home_id=(str(raw["home_id"]).strip() or None) if raw.get("home_id") else None,
        days=days,
        day_payloads=payloads,
        comfort=comfort,
        setback=setback,
        preheat=preheat,
        settings=settings,
        holiday=holiday,
    )


def _get(store: RoomStore, room_id: str) -> CoordinatorRoom | None:
    try:
        return store.get(room_id)
    except RoomStoreError:
        return None


def _setpoint(value: Any, present: Sequence[DanfossDevice], label: str) -> float:
    return (
        validate_setpoint(value, present) if present else validate_step_setpoint(value, label=label)
    )


def _holiday(
    raw: Any, store: RoomStore, room_id: str, default_tz: tzinfo | None
) -> dict[str, Any] | None:
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise PlanError("holiday must be an object")
    holiday_id = str(raw.get("holiday_id") or "").strip()
    if not holiday_id:
        raise PlanError("a plan holiday needs a holiday_id (one fixed id per room)")
    if not raw.get("start"):
        # Never "now": every rerun would see a different holiday and rewrite it.
        raise PlanError("a plan holiday needs an explicit start")
    known = {r.room_id for r in store.rooms()} | {room_id}
    try:
        start, end, temperature, _rooms = validate_holiday(
            start=raw.get("start"),
            end=raw.get("end"),
            temperature=raw.get("temperature"),
            room_ids=[room_id],
            known_room_ids=known,
            default_tz=default_tz,
        )
    except HolidayValidationError as err:
        raise PlanError(f"invalid holiday: {err}") from err
    try:
        current = store.get_holiday(holiday_id)
    except RoomStoreError:
        current = None
    other = set(current.room_ids) - {room_id} if current is not None else set()
    if other:
        raise PlanError(
            f"holiday {holiday_id!r} also covers {sorted(other)}: a plan holiday belongs to "
            "its room only (nothing was applied)"
        )
    name = str(raw.get("name") or "Holiday").strip() or "Holiday"
    return {
        "holiday_id": holiday_id,
        "name": name,
        "start": start,
        "end": end,
        "temperature": temperature,
    }


# --- diff ----------------------------------------------------------------------------------------


def _same_addresses(a: Sequence[str], b: Sequence[str]) -> bool:
    return {normalize_address(x) for x in a} == {normalize_address(x) for x in b}


def _same_float(a: Any, b: Any) -> bool:
    try:
        return abs(float(a) - float(b)) < 0.05
    except (TypeError, ValueError):
        return False


def diff_plan(
    plan: RoomPlan,
    room: CoordinatorRoom | None,
    holiday: CoordinatorHoliday | None,
    present: Sequence[DanfossDevice],
    *,
    default_tz: tzinfo | None,
) -> list[PlanStep]:
    """One :class:`PlanStep` per step of :data:`STEP_ORDER`, ``needed`` when it differs."""
    steps: list[PlanStep] = []

    # 1. Room, members, sensor (store only).
    changes: dict[str, Any] = {}
    if room is None:
        changes = {"create": True, "name": plan.name, "members": list(plan.members)}
        if plan.sensor:
            changes["sensor"] = plan.sensor
    else:
        if room.name != plan.name:
            changes["name"] = plan.name
        if not _same_addresses(room.members, plan.members):
            changes["members"] = list(plan.members)
        cur_sensor = normalize_address(room.sensor) if room.sensor else None
        new_sensor = normalize_address(plan.sensor) if plan.sensor else None
        if cur_sensor != new_sensor:
            changes["sensor"] = plan.sensor
    steps.append(PlanStep(STEP_ROOM, bool(changes), changes))

    # 2. Schedule (compared with the stored canonical schedule, never with the mode).
    changes = {}
    desired = room.desired if room else {}
    if plan.days is not None:
        stored = room.schedule if room and isinstance(room.schedule, Mapping) else {}
        if stored.get("days") != plan.days:
            changes["days"] = plan.days
        if not _same_float(stored.get("comfort"), plan.comfort):
            changes["comfort"] = plan.comfort
        if not _same_float(stored.get("setback"), plan.setback):
            changes["setback"] = plan.setback
        if plan.preheat is not None and bool(desired.get("preheat", False)) is not plan.preheat:
            changes["preheat"] = plan.preheat
    steps.append(PlanStep(STEP_SCHEDULE, bool(changes), changes))

    # 3. Settings: the stored desired state, and what the heads report.
    changes = {}
    for key, value in plan.settings.items():
        if key not in _SETTINGS_STEP_KEYS:
            continue
        differs = key not in desired or desired[key] != value
        for dev in present:
            reported = _reported(dev, key)
            if reported is not None and (
                not _same_float(reported, value) if isinstance(value, float) else reported != value
            ):
                differs = True
        if differs:
            changes[key] = value
    steps.append(PlanStep(STEP_SETTINGS, bool(changes), changes))

    # 4. Holiday (compared on parsed values).
    changes = {}
    if plan.holiday is not None:
        want = plan.holiday
        if holiday is None:
            changes = dict(want)
        else:
            for key in ("start", "end"):
                cur = parse_iso_datetime(getattr(holiday, key), default_tz=default_tz)
                new = parse_iso_datetime(want[key], default_tz=default_tz)
                if cur != new:
                    changes[key] = want[key]
            if not _same_float(holiday.temperature, want["temperature"]):
                changes["temperature"] = want["temperature"]
            if tuple(holiday.room_ids) != (plan.room_id,):
                changes["room_ids"] = [plan.room_id]
            if holiday.name != want["name"]:
                changes["name"] = want["name"]
    steps.append(PlanStep(STEP_HOLIDAY, bool(changes), changes))
    return steps


def _reported(dev: DanfossDevice, key: str) -> Any:
    return getattr(dev, key, None)
