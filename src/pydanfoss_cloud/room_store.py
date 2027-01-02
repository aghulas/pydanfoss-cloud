"""Room store of the standalone room coordinator (``docs/z2m-parity.md``).

Section numbers (§) in this module: the design, ``docs/z2m-cloud-parity.md`` of ``ha-danfoss-ally``
at the 2027.1.2 tag.

The coordinator owns heads that live on a Zigbee2MQTT coordinator with **no Danfoss gateway and no
cloud** (§6). A Zigbee2MQTT room has no server-side existence, so the
coordinator keeps its own definition of rooms here: one JSON file in the add-on's data folder.

Pure data layer — no MQTT, no Home Assistant, no network. The coordinator daemon
(:mod:`pydanfoss_cloud.room_coordinator`) loads this store, aggregates the members' **reported**
state against it, and mutates it on ``<base>/bridge/request/room/*``.

Stage 1 (read-only coordinator) scope: the store is the only thing a ``room/*`` request changes —
a **room definition**, never a head. No ``/set`` is ever published from a request. The
``desired`` and ``schedule`` fields exist in the model (they are what later write stages fan out),
but nothing in Stage 1 drives a head from them; they only feed the read-only ``desired`` / ``drift``
view (§5, "publishes what the heads report, never what it asked").

Invariant (§5.1 "Single owner per head"): a head belongs to **at most one** room. The mutators
refuse a member already owned by another room.

Runtime arming: the store also keeps the set of rooms armed **at run time** (``room/arm``), so an
arming survives a restart without touching the add-on's ``armed_rooms`` option. The coordinator's
effective armed set is that option **union** this set; deleting a room drops its runtime arming.

Open windows: the heads the coordinator itself told that a window is open (:class:`RoomWindow`), so
that after a restart it clears those and no others.
"""

from __future__ import annotations

import contextlib
import json
import os
import secrets
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime
from pathlib import Path
from typing import Any, Self

STORE_VERSION = 1


class RoomStoreError(ValueError):
    """A ``room/*`` request that cannot be applied (unknown room, duplicate member, bad input)."""


def normalize_address(address: str) -> str:
    """Canonical form of a Zigbee address for comparison (lowercase, no ``0x`` prefix).

    Members are kept verbatim as the bridge publishes them (usually ``0x...``); matching a member
    to a reported device is done on this normalized form so ``0xABCD`` and ``abcd`` are one head.
    """
    return address.strip().lower().removeprefix("0x")


@dataclass(frozen=True)
class CoordinatorRoom:
    """One coordinator-defined room: a set of heads on one bridge prefix, plus an optional sensor.

    - ``members`` / ``sensor`` are Zigbee addresses as the bridge publishes them (``ieee_address``).
    - ``desired`` is the room's wanted state (setpoint, mode, room-wide settings). Empty in Stage 1
      until a write stage fills it; read only for the ``desired`` / ``drift`` view meanwhile.
    - ``schedule`` is the room's weekly schedule in the coordinator's own shape (filled by Stage 4).
    - ``settings_pending`` marks room settings (site defaults merged at ``room/create``) stored in
      ``desired`` but not yet sent to the heads: the coordinator sends them once, at the first tick
      where the room is armed and every member is online.
    - ``home_id`` / ``home_name`` label the home (building) the room belongs to. The name is kept
      here because the Danfoss account no longer gives it once the home has left the account.
    """

    room_id: str
    name: str
    prefix: str
    home_id: str | None = None
    members: tuple[str, ...] = ()
    sensor: str | None = None
    desired: dict[str, Any] = field(default_factory=dict)
    schedule: dict[str, Any] | None = None
    settings_pending: bool = False
    home_name: str | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "room_id": self.room_id,
            "name": self.name,
            "prefix": self.prefix,
            "home_id": self.home_id,
            "members": list(self.members),
            "sensor": self.sensor,
            "desired": dict(self.desired),
            "schedule": self.schedule,
        }
        if self.settings_pending:
            out["settings_pending"] = True
        if self.home_name:
            out["home_name"] = self.home_name
        return out

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> CoordinatorRoom:
        room_id = str(raw.get("room_id") or "").strip()
        name = str(raw.get("name") or room_id).strip()
        prefix = str(raw.get("prefix") or "").strip().rstrip("/")
        if not room_id or not prefix:
            raise RoomStoreError("a stored room needs a room_id and a prefix")
        members = tuple(str(m).strip() for m in (raw.get("members") or []) if str(m).strip())
        sensor_raw = raw.get("sensor")
        sensor = str(sensor_raw).strip() or None if sensor_raw else None
        desired = dict(raw["desired"]) if isinstance(raw.get("desired"), Mapping) else {}
        schedule = raw.get("schedule") if isinstance(raw.get("schedule"), Mapping) else None
        return cls(
            room_id=room_id,
            name=name,
            prefix=prefix,
            home_id=(str(raw["home_id"]).strip() or None) if raw.get("home_id") else None,
            members=members,
            sensor=sensor,
            desired=desired,
            schedule=dict(schedule) if schedule is not None else None,
            settings_pending=bool(raw.get("settings_pending", False)),
            home_name=(str(raw["home_name"]).strip() or None) if raw.get("home_name") else None,
        )


def _new_room_id() -> str:
    return f"room-{secrets.token_hex(4)}"


def _new_holiday_id() -> str:
    return f"holiday-{secrets.token_hex(4)}"


@dataclass(frozen=True)
class CoordinatorHoliday:
    """One coordinator-managed holiday entry (§5.4, Stage 7).

    - ``start`` and ``end`` are ISO-8601 datetime strings.
    - ``temperature`` is the held away setpoint (°C).
    - ``room_ids`` lists the targeted coordinator rooms.
    - ``active`` records whether the coordinator has entered the holiday period (persisted so a
      missed end edge while stopped is reconciled immediately on restart).
    - ``saved_modes`` records each room's mode before the holiday started.
    """

    holiday_id: str
    start: str
    end: str
    temperature: float
    room_ids: tuple[str, ...] = ()
    name: str = "Holiday"
    active: bool = False
    saved_modes: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "holiday_id": self.holiday_id,
            "name": self.name,
            "start": self.start,
            "end": self.end,
            "temperature": self.temperature,
            "room_ids": list(self.room_ids),
            "active": self.active,
            "saved_modes": dict(self.saved_modes),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> CoordinatorHoliday:
        hid = str(raw.get("holiday_id") or "").strip()
        start = str(raw.get("start") or "").strip()
        end = str(raw.get("end") or "").strip()
        if not hid or not start or not end:
            raise RoomStoreError("a stored holiday needs holiday_id, start and end")
        try:
            temp = float(raw["temperature"])
        except (KeyError, TypeError, ValueError) as err:
            raise RoomStoreError(f"holiday {hid!r} needs a numeric temperature") from err
        room_ids = tuple(str(r).strip() for r in (raw.get("room_ids") or []) if str(r).strip())
        saved = raw.get("saved_modes")
        saved_modes = (
            {str(k): str(v) for k, v in saved.items()} if isinstance(saved, Mapping) else {}
        )
        return cls(
            holiday_id=hid,
            name=str(raw.get("name") or "Holiday").strip() or "Holiday",
            start=start,
            end=end,
            temperature=temp,
            room_ids=room_ids,
            active=bool(raw.get("active", False)),
            saved_modes=saved_modes,
        )


def _date_or(value: Any, fallback: str) -> str:
    try:
        datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return fallback
    return str(value)


@dataclass(frozen=True)
class RoomHold:
    """One bounded hold of a room (``docs/room-hold.md``), kept until its end is well past.

    - ``state``: ``active``, then ``returning`` (heads owed their return), then ``closed``.
    - ``heads``: normalized address -> ``pose`` / ``held`` / ``failed`` / ``replaced``,
      then ``owed`` / ``returned``.
    - ``target``: what the heads are being returned to, so that a change is seen after a restart.
    """

    hold_id: str
    room_id: str
    setpoint: float
    start: str
    end: str
    members: tuple[str, ...]
    heads: dict[str, str]
    state: str = "active"
    reason: str = ""
    target: str = ""
    returning_since: str | None = None
    closed_at: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {**asdict(self), "members": list(self.members)}

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> Self:
        try:
            members = tuple(str(m) for m in raw["members"])
            state = str(raw["state"])
            if state not in ("active", "returning", "closed"):
                raise ValueError(f"unknown state {state!r}")
            start, end = str(raw["start"]), str(raw["end"])
            datetime.fromisoformat(start)
            datetime.fromisoformat(end)
            stored = raw.get("heads")
            phases = stored if isinstance(stored, Mapping) else {}
            # Anything unreadable falls on the safe side: written again, returned again.
            fallback, allowed = {
                "active": ("pose", {"held", "failed", "replaced"}),
                "returning": ("owed", {"returned", "check"}),
                "closed": ("owed", {"returned"}),
            }[state]
            return cls(
                hold_id=str(raw["hold_id"]),
                room_id=str(raw["room_id"]),
                setpoint=float(raw["setpoint"]),
                start=start,
                end=end,
                members=members,
                heads={
                    a: phases[a] if phases.get(a) in allowed else fallback
                    for a in map(normalize_address, members)
                },
                state=state,
                reason=str(raw.get("reason") or ""),
                target=str(raw.get("target") or ""),
                returning_since=_date_or(raw.get("returning_since"), end)
                if state == "returning"
                else raw.get("returning_since"),
                closed_at=_date_or(raw.get("closed_at"), end) if state == "closed" else None,
            )
        except (KeyError, TypeError, ValueError) as err:
            raise RoomStoreError(f"invalid stored hold: {err}") from err


class RoomTransition(RoomHold):
    """A holiday edge that some heads of a room still owe (``docs/holiday-transitions.md``).

    Followed like the return of a hold, but it refuses no request: it brings the heads to
    ``room.desired``, whatever that becomes. At most one per room; ``hold_id`` derives from it.

    A head in ``check`` should already be on its schedule: it is read, and owed only if it is not.
    """

    PENDING = ("owed", "check")

    def retarget(self, target: str) -> Self:
        """A later request: every head still followed is owed that instead."""
        heads = {a: "owed" if p == "check" else p for a, p in self.heads.items()}
        return replace(self, target=target, heads=heads)

    @classmethod
    def begin(
        cls, room: CoordinatorRoom, *, leaving: float, target: str, since: str
    ) -> RoomTransition:
        """Every head of ``room`` is owed ``target``; ``leaving`` is the setpoint they come from."""
        return cls(
            hold_id=f"holiday:{room.room_id}",
            room_id=room.room_id,
            setpoint=leaving,
            start=since,
            end=since,
            members=room.members,
            heads={normalize_address(a): "owed" for a in room.members},
            state="returning",
            target=target,
            returning_since=since,
        )


@dataclass(frozen=True)
class RoomWindow:
    """The open window of a room, as far as this coordinator drives it (``propagate_window_open``).

    - ``since``: when the opening was seen (ISO), or ``None`` once it is over.
    - ``sources``: the heads that saw it themselves.
    - ``heads``: the heads we wrote ``window_open_external`` to and that are not read back clear.
    - ``shown``: those of ``heads`` that have reported it open once.
    - ``spent``: heads silent since an opening that reached its maximum duration.

    All addresses are normalized.
    """

    since: str | None = None
    sources: tuple[str, ...] = ()
    heads: tuple[str, ...] = ()
    shown: tuple[str, ...] = ()
    spent: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "since": self.since,
            "sources": list(self.sources),
            "heads": list(self.heads),
            "shown": list(self.shown),
            "spent": list(self.spent),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> RoomWindow:
        """Never raises: what cannot be read is left out, and a head left out is not touched."""

        def _addresses(value: Any) -> tuple[str, ...]:
            items = value if isinstance(value, list) else []
            return tuple(normalize_address(a) for a in items if isinstance(a, str) and a.strip())

        since = raw.get("since")
        sources = _addresses(raw.get("sources"))
        try:
            datetime.fromisoformat(since)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            since, sources = None, ()
        heads, shown, spent = (_addresses(raw.get(key)) for key in ("heads", "shown", "spent"))
        return cls(since, sources, heads, shown, spent)


class RoomStore:
    """In-memory room & holiday map backed by a JSON file. All mutators persist on success.

    Not thread-safe by itself: the coordinator calls it under its lock.
    """

    def __init__(self, path: str | Path | None = None) -> None:
        self._path: Path | None = Path(path) if path is not None else None
        self._rooms: dict[str, CoordinatorRoom] = {}
        self._holidays: dict[str, CoordinatorHoliday] = {}
        self._armed: set[str] = set()
        self._holds: dict[str, RoomHold] = {}
        self._transitions: dict[str, RoomTransition] = {}  # by room
        self._windows: dict[str, RoomWindow] = {}  # by room
        self._batching = False
        self._unsaved = False

    # --- persistence ---------------------------------------------------------------------------

    def load(self) -> RoomStore:
        """Load from disk if the file exists; an absent or empty file is an empty store."""
        self._rooms = {}
        self._holidays = {}
        self._armed = set()
        self._holds = {}
        self._transitions = {}
        self._windows = {}
        if self._path is None or not self._path.exists():
            return self
        raw = self._path.read_text(encoding="utf-8").strip()
        if not raw:
            return self
        data = json.loads(raw)
        rooms = data.get("rooms", []) if isinstance(data, Mapping) else []
        for entry in rooms:
            if isinstance(entry, Mapping):
                room = CoordinatorRoom.from_dict(entry)
                self._rooms[room.room_id] = room
        holidays = data.get("holidays", []) if isinstance(data, Mapping) else []
        for entry in holidays:
            if isinstance(entry, Mapping):
                hol = CoordinatorHoliday.from_dict(entry)
                self._holidays[hol.holiday_id] = hol
        holds = data.get("holds", []) if isinstance(data, Mapping) else []
        for entry in holds:
            if isinstance(entry, Mapping):
                hold = RoomHold.from_dict(entry)
                self._holds[hold.hold_id] = hold
        transitions = data.get("transitions", []) if isinstance(data, Mapping) else []
        for entry in transitions:
            if isinstance(entry, Mapping):
                owed = RoomTransition.from_dict({**entry, "state": "returning"})
                if owed.room_id in self._rooms:
                    self._transitions[owed.room_id] = owed
        windows = data.get("windows") if isinstance(data, Mapping) else None
        if isinstance(windows, Mapping):
            self._windows = {
                rid: RoomWindow.from_dict(entry)
                for rid, entry in windows.items()
                if rid in self._rooms and isinstance(entry, Mapping)
            }
        armed = data.get("armed_rooms", []) if isinstance(data, Mapping) else []
        if isinstance(armed, list):
            # An arming whose room is gone (file edited by hand) is dropped, never kept dangling.
            self._armed = {str(r).strip() for r in armed if str(r).strip() in self._rooms}
        return self

    @contextlib.contextmanager
    def batch(self, *, undo: bool) -> Iterator[None]:
        """Save the changes made inside in one write: a power cut leaves all of them, or none.

        With ``undo``, a failure (the write included) also takes them back in memory. Not nested.
        """
        if self._batching:
            raise RuntimeError("a batch is already open")
        names = ("_rooms", "_holidays", "_armed", "_holds", "_transitions", "_windows")
        before = {name: getattr(self, name).copy() for name in names} if undo else {}
        self._batching, self._unsaved = True, False
        try:
            try:
                yield
            finally:
                self._batching = False
            if self._unsaved:
                self.save()
        except BaseException:
            for name, value in before.items():
                setattr(self, name, value)
            raise

    def save(self) -> None:
        """Atomically write the store to disk (no-op when no path was configured)."""
        if self._batching:
            self._unsaved = True
            return
        self._write()

    def _write(self) -> None:
        if self._path is None:
            return
        self._path.parent.mkdir(parents=True, exist_ok=True)
        payload: dict[str, Any] = {
            "version": STORE_VERSION,
            "rooms": [r.to_dict() for r in self._rooms.values()],
        }
        if self._holidays:
            payload["holidays"] = [h.to_dict() for h in self._holidays.values()]
        if self._armed:
            payload["armed_rooms"] = sorted(self._armed)
        if self._holds:
            payload["holds"] = [h.to_dict() for h in self._holds.values()]
        if self._transitions:
            payload["transitions"] = [t.to_dict() for t in self._transitions.values()]
        if self._windows:
            payload["windows"] = {rid: w.to_dict() for rid, w in self._windows.items()}
        owes = bool(self._holds or self._transitions or self._windows)
        tmp = self._path.with_suffix(self._path.suffix + ".tmp")
        with tmp.open("w", encoding="utf-8") as handle:
            handle.write(json.dumps(payload, indent=2, sort_keys=True))
            if owes:
                # A return owed to a head must survive a power cut right after the first write.
                handle.flush()
                os.fsync(handle.fileno())
        tmp.replace(self._path)
        if owes:
            # The renaming too. Not every system can sync a folder: the file itself is safe.
            with contextlib.suppress(OSError):
                folder = os.open(self._path.parent, os.O_RDONLY)
                try:
                    os.fsync(folder)
                finally:
                    os.close(folder)

    # --- reads ---------------------------------------------------------------------------------

    def rooms(self) -> list[CoordinatorRoom]:
        return list(self._rooms.values())

    def get(self, room_id: str) -> CoordinatorRoom:
        try:
            return self._rooms[room_id]
        except KeyError:
            raise RoomStoreError(f"unknown room {room_id!r}") from None

    def __len__(self) -> int:
        return len(self._rooms)

    # --- mutators (persist on success) ---------------------------------------------------------

    def create(
        self,
        name: str,
        prefix: str,
        *,
        members: Iterable[str] = (),
        sensor: str | None = None,
        home_id: str | None = None,
        room_id: str | None = None,
        desired: Mapping[str, Any] | None = None,
        settings_pending: bool = False,
        home_name: str | None = None,
    ) -> CoordinatorRoom:
        name = (name or "").strip()
        prefix = (prefix or "").strip().rstrip("/")
        if not name:
            raise RoomStoreError("a room needs a name")
        if not prefix:
            raise RoomStoreError("a room needs a bridge prefix")
        rid = (room_id or "").strip() or _new_room_id()
        if rid in self._rooms:
            raise RoomStoreError(f"room {rid!r} already exists")
        member_tuple = self._clean_members(members)
        self._check_owner_free(member_tuple, owner=None)
        room = CoordinatorRoom(
            room_id=rid,
            name=name,
            prefix=prefix,
            home_id=(home_id or None),
            members=member_tuple,
            sensor=(sensor or None),
            desired=dict(desired or {}),
            settings_pending=settings_pending,
            home_name=(home_name or None),
        )
        self._rooms[rid] = room
        self.save()
        return room

    def rename(self, room_id: str, name: str) -> CoordinatorRoom:
        name = (name or "").strip()
        if not name:
            raise RoomStoreError("a room needs a name")
        room = replace(self.get(room_id), name=name)
        self._rooms[room_id] = room
        self.save()
        return room

    def set_home(
        self, room_ids: Iterable[str], home_id: str | None, home_name: str | None = None
    ) -> list[CoordinatorRoom]:
        """Record the home (building) existing rooms belong to, and its name; all or nothing.

        Without ``home_name``, a room that stays in the same home keeps the name it had.

        A label only: it changes nothing else in the room and writes nothing to a head.
        """
        ids = self._clean_ids(room_ids)
        rooms = []
        for rid in ids:
            room = self.get(rid)  # raise if unknown
            kept = room.home_name if home_id is not None and room.home_id == home_id else None
            rooms.append(replace(room, home_id=home_id, home_name=home_name or kept))
        for room in rooms:
            self._rooms[room.room_id] = room
        self.save()
        return rooms

    def set_members(self, room_id: str, members: Iterable[str]) -> CoordinatorRoom:
        room = self.get(room_id)
        member_tuple = self._clean_members(members)
        self._check_owner_free(member_tuple, owner=room_id)
        room = replace(room, members=member_tuple)
        self._rooms[room_id] = room
        self.save()
        return room

    def set_sensor(self, room_id: str, sensor: str | None) -> CoordinatorRoom:
        room = replace(self.get(room_id), sensor=(sensor or None))
        self._rooms[room_id] = room
        self.save()
        return room

    def update_desired(
        self,
        room_id: str,
        changes: Mapping[str, Any],
        *,
        remove_keys: Iterable[str] = (),
    ) -> CoordinatorRoom:
        """Merge ``changes`` (and drop ``remove_keys``) on ``room.desired`` and persist (§5).

        The desired state is what a write stage *asked* for; the ``drift`` view compares it to what
        the heads **report**. Seeding it does not touch a head — it is a definition update only.
        """
        room = self.get(room_id)
        desired = dict(room.desired)
        for key in remove_keys:
            desired.pop(key, None)
        desired.update(changes)
        room = replace(room, desired=desired)
        self._rooms[room_id] = room
        self.save()
        return room

    def set_settings_pending(self, room_id: str, pending: bool) -> CoordinatorRoom:
        room = replace(self.get(room_id), settings_pending=pending)
        self._rooms[room_id] = room
        self.save()
        return room

    def set_schedule(self, room_id: str, schedule: Mapping[str, Any] | None) -> CoordinatorRoom:
        """Persist a room's weekly schedule definition and return the updated room."""
        room = replace(self.get(room_id), schedule=dict(schedule) if schedule is not None else None)
        self._rooms[room_id] = room
        self.save()
        return room

    def delete(self, room_id: str) -> None:
        self.get(room_id)  # raise if unknown
        del self._rooms[room_id]
        self._armed.discard(room_id)
        self._transitions.pop(room_id, None)
        self._windows.pop(room_id, None)
        self.save()

    # --- runtime arming -------------------------------------------------------------------------

    def armed_rooms(self) -> frozenset[str]:
        """Rooms armed at run time (``room/arm``), persisted; the add-on option is not included."""
        return frozenset(self._armed)

    def arm(self, room_ids: Iterable[str]) -> list[str]:
        """Arm existing rooms at run time; all or nothing. Return the ids newly armed."""
        ids = self._clean_ids(room_ids)
        for rid in ids:
            self.get(rid)  # raise if unknown: nothing is armed
        added = [rid for rid in ids if rid not in self._armed]
        if added:
            self._armed.update(added)
            self.save()
        return added

    def disarm(self, room_ids: Iterable[str]) -> list[str]:
        """Drop the runtime arming of existing rooms; all or nothing. Return the ids disarmed."""
        ids = self._clean_ids(room_ids)
        for rid in ids:
            self.get(rid)
        removed = [rid for rid in ids if rid in self._armed]
        if removed:
            self._armed.difference_update(removed)
            for rid in removed:
                # Left as they are: armed again later, the room must not clear them.
                self._windows.pop(rid, None)
            self.save()
        return removed

    # --- holidays (Stage 7) --------------------------------------------------------------------

    def holidays(self) -> list[CoordinatorHoliday]:
        return list(self._holidays.values())

    def get_holiday(self, holiday_id: str) -> CoordinatorHoliday:
        try:
            return self._holidays[holiday_id]
        except KeyError:
            raise RoomStoreError(f"unknown holiday {holiday_id!r}") from None

    def upsert_holiday(
        self,
        *,
        start: str,
        end: str,
        temperature: float,
        room_ids: Iterable[str],
        name: str = "Holiday",
        holiday_id: str | None = None,
        active: bool | None = None,
        saved_modes: Mapping[str, str] | None = None,
    ) -> CoordinatorHoliday:
        hid = (holiday_id or "").strip() or _new_holiday_id()
        existing = self._holidays.get(hid)
        rooms = tuple(str(r).strip() for r in room_ids if str(r).strip())
        if not rooms:
            raise RoomStoreError("a holiday requires at least one room_id")
        for rid in rooms:
            self.get(rid)  # verify every room exists
        hol = CoordinatorHoliday(
            holiday_id=hid,
            name=(name or "Holiday").strip() or "Holiday",
            start=start,
            end=end,
            temperature=float(temperature),
            room_ids=rooms,
            active=existing.active if active is None and existing is not None else bool(active),
            saved_modes=(
                dict(existing.saved_modes)
                if saved_modes is None and existing is not None
                else dict(saved_modes or {})
            ),
        )
        self._holidays[hid] = hol
        self.save()
        return hol

    def update_holiday_state(
        self,
        holiday_id: str,
        *,
        active: bool,
        saved_modes: Mapping[str, str] | None = None,
    ) -> CoordinatorHoliday:
        existing = self.get_holiday(holiday_id)
        hol = replace(
            existing,
            active=active,
            saved_modes=(
                dict(saved_modes) if saved_modes is not None else dict(existing.saved_modes)
            ),
        )
        self._holidays[holiday_id] = hol
        self.save()
        return hol

    def delete_holiday(self, holiday_id: str) -> None:
        self.get_holiday(holiday_id)  # raise if unknown
        del self._holidays[holiday_id]
        self.save()

    # --- holds (``docs/room-hold.md``) ----------------------------------------------------------

    def holds(self) -> list[RoomHold]:
        return list(self._holds.values())

    def find_hold(self, hold_id: str) -> RoomHold | None:
        return self._holds.get(hold_id)

    def open_hold(self, room_id: str) -> RoomHold | None:
        """The hold that is active on ``room_id`` or still owes it a return."""
        return next(
            (h for h in self._holds.values() if h.room_id == room_id and h.state != "closed"), None
        )

    def add_hold(self, hold: RoomHold) -> None:
        """Store a new hold; without a safe copy on disk it is refused and forgotten.

        It takes over a holiday edge still owed: it will owe every head of the room its return.
        """
        self._holds[hold.hold_id] = hold
        owed = self._transitions.pop(hold.room_id, None)
        try:
            self.save()
        except OSError as err:
            del self._holds[hold.hold_id]
            if owed is not None:
                self._transitions[hold.room_id] = owed
            raise RoomStoreError(f"the hold cannot be stored: {err}") from err

    def update_holds(self, holds: Iterable[RoomHold], *, drop: Iterable[str] = ()) -> None:
        """Record the progress of known holds and drop expired ones, in one write."""
        for hold in holds:
            self._holds[hold.hold_id] = hold
        for hold_id in drop:
            self._holds.pop(hold_id, None)
        self.save()

    # --- holiday edges still owed (``docs/holiday-transitions.md``) ------------------------------

    def transitions(self) -> list[RoomTransition]:
        return list(self._transitions.values())

    def transition(self, room_id: str) -> RoomTransition | None:
        return self._transitions.get(room_id)

    def begin_transition(self, transition: RoomTransition, room: CoordinatorRoom) -> None:
        """Record what ``room`` must become together with the heads that owe it, in one write."""
        self._rooms[room.room_id] = room
        self._transitions[room.room_id] = transition
        self.save()

    def update_transition(self, transition: RoomTransition) -> None:
        self._transitions[transition.room_id] = transition
        self.save()

    def drop_transition(self, room_id: str) -> None:
        if self._transitions.pop(room_id, None) is not None:
            self.save()

    # --- open windows --------------------------------------------------------------------------

    def windows(self) -> dict[str, RoomWindow]:
        return dict(self._windows)

    def set_window(self, room_id: str, window: RoomWindow | None) -> None:
        """Record the heads driven in a room; nothing changes in memory if it cannot be saved."""
        before = self._windows.copy()
        if before.get(room_id) == window:
            return
        if window is None:
            del self._windows[room_id]
        else:
            self._windows[room_id] = window
        try:
            self.save()
        except OSError:
            self._windows = before
            raise

    # --- helpers -------------------------------------------------------------------------------

    @staticmethod
    def _clean_ids(room_ids: Iterable[str]) -> list[str]:
        ids = list(dict.fromkeys(str(r).strip() for r in room_ids if str(r).strip()))
        if not ids:
            raise RoomStoreError("room_id or room_ids is required")
        return ids

    @staticmethod
    def _clean_members(members: Iterable[str]) -> tuple[str, ...]:
        seen: dict[str, str] = {}
        for raw in members:
            addr = str(raw).strip()
            if not addr:
                continue
            seen.setdefault(normalize_address(addr), addr)
        return tuple(seen.values())

    def _check_owner_free(self, members: tuple[str, ...], *, owner: str | None) -> None:
        """Enforce §5.1: no member may already belong to a different room."""
        wanted = {normalize_address(m) for m in members}
        for room in self._rooms.values():
            if room.room_id == owner:
                continue
            clash = wanted & {normalize_address(m) for m in room.members}
            if clash:
                raise RoomStoreError(
                    f"head(s) {sorted(clash)} already belong to room {room.room_id!r}"
                )
