"""Control loops for the standalone room coordinator (``docs/z2m-parity.md``).

Section numbers (§) in this module: the design, ``docs/z2m-cloud-parity.md`` of ``ha-danfoss-ally``
at the 2027.1.2 tag.

Pure state trackers with injectable timestamps (no MQTT, no threads, no network), used by
:mod:`pydanfoss_cloud.room_coordinator`:

- **Stage 3 (Room sensor feed)** + **Stage 6 (Load balancing)** via :class:`RoomTelemetryTracker`:
  event-driven and keep-alive external-sensor writes (both ``radiator_covered`` modes), 30-min
  sensor silence -> ``-8000``, load mean across ``load_balancing_enable`` rooms, and per-head 5-min
  radio budget coalescing (sensor + load share one ``/set``).
- **Stage 5 (Reconciliation)** via :class:`ReconcileTracker`: compares reported state against
  ``room.desired`` (via :func:`~pydanfoss_cloud.room_view.member_drift_keys`), rewrites a differing
  head at most once an hour and three times in a row, then stops and flags it as drifting.
- **Stage 7 (Open window across a room)** via :class:`WindowPropagationTracker`: when a member
  reports an internal open window, sets ``window_open_external`` on the other members until it
  closes or a maximum duration elapses. Each head driven is followed until it is read back clear,
  across a lost message, an offline head or a restart.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from .decode import DanfossDevice
from .room_store import CoordinatorRoom, RoomWindow, normalize_address
from .room_view import (
    expected_scheduled_setpoint,
    member_drift_keys,
    within_schedule_transition_grace,
)
from .write_job import parse_iso_datetime
from .z2m_contract import encode_z2m_set_command

# Stage 3 — External sensor timing (§3, §5.6)
SENSOR_DELTA_C = 0.2
SENSOR_MIN_INTERVAL_COVERED_S = 300.0  # 5 min (radiator_covered=True or unknown)
SENSOR_KEEP_ALIVE_COVERED_S = 1200.0  # 20 min (< 35 min head reset)
SENSOR_MIN_INTERVAL_OFFSET_S = 1800.0  # 30 min (radiator_covered=False)
SENSOR_KEEP_ALIVE_OFFSET_S = 7200.0  # 2 h (< 3 h head reset)
SENSOR_SILENCE_TIMEOUT_S = 1800.0  # 30 min without sensor message -> -8000 once
SENSOR_DISABLED_C = -80.0  # encodes to -8000 (0.01 °C)

# Stage 6 — Load balancing (§5.6)
LOAD_MEAN_DELTA = 25
LOAD_MEAN_REFRESH_S = 900.0  # 15 min
LOAD_DISABLED_RAW = -8000
# Danfoss Feature Catalogue AU417130778872 §2.2: the gateway must discard estimates below -500 (down
# to -8000, invalid/inactive) and older than 90 min, then average the other heads of the room.
LOAD_ESTIMATE_MIN_VALID = -500
LOAD_ESTIMATE_MAX_AGE_S = 5400.0  # 90 min

# Radio budget (§5.8)
TELEMETRY_MIN_INTERVAL_S = 300.0  # at most one telemetry write per head every 5 min

# Stage 5 — Reconciliation (§5.5)
RECONCILE_COOLDOWN_S = 3600.0  # at most once an hour
RECONCILE_MAX_ATTEMPTS = 3  # at most 3 times in a row

# Stage 7 — Open window across a room (§5.7)
WINDOW_OPEN_MAX_DURATION_S = 1800.0  # 30 min safety cap
WINDOW_RETRY_DELAYS_S = (300.0, 900.0, 3600.0)  # the last one repeats (§5.8: 5 min at least)
WINDOW_ECHO_S = 60.0  # a report this soon after a write may only repeat what was known before


@dataclass
class _HeadSensorFeed:
    value: float | None = None  # None when disabled / -8000 / never fed
    sent_at: float | None = None


@dataclass
class _RoomLoadFeed:
    last_mean: int | None = None
    sent_at: float | None = None
    active_members: set[str] = field(default_factory=set)  # normalized addresses


class RoomTelemetryTracker:
    """Tracks Stage 3 (external sensor feed) and Stage 6 (load mean) with §5.8 coalescing."""

    def __init__(
        self,
        *,
        telemetry_min_interval_s: float = TELEMETRY_MIN_INTERVAL_S,
        sensor_silence_timeout_s: float = SENSOR_SILENCE_TIMEOUT_S,
    ) -> None:
        self._min_interval_s = telemetry_min_interval_s
        self._silence_timeout_s = sensor_silence_timeout_s
        self._sensor_last_seen: dict[str, float] = {}
        self._sensor_feeds: dict[str, _HeadSensorFeed] = {}
        self._load_feeds: dict[str, _RoomLoadFeed] = {}
        self._load_last_seen: dict[str, float] = {}
        self._last_head_write: dict[str, float] = {}

    def note_sensor_seen(self, sensor_addr: str, now: float) -> None:
        self._sensor_last_seen[normalize_address(sensor_addr)] = now

    def note_load_seen(self, head_addr: str, now: float) -> None:
        """Record that a head's state message carried its ``load_estimate`` (even unchanged)."""
        self._load_last_seen[normalize_address(head_addr)] = now

    def drop_room(self, room_id: str) -> None:
        self._load_feeds.pop(room_id, None)

    def _sensor_cadence(self, dev: DanfossDevice) -> tuple[float, float]:
        """Return ``(min_interval_s, keep_alive_s)`` for ``dev.radiator_covered`` (§5.6)."""
        if dev.radiator_covered is False:
            return SENSOR_MIN_INTERVAL_OFFSET_S, SENSOR_KEEP_ALIVE_OFFSET_S
        return max(self._min_interval_s, SENSOR_MIN_INTERVAL_COVERED_S), SENSOR_KEEP_ALIVE_COVERED_S

    def _planned_sensor_temp(
        self,
        dev: DanfossDevice,
        sensor: DanfossDevice | None,
        sensor_addr: str,
        now: float,
    ) -> tuple[float | None, float | None, bool]:
        """Return ``(payload_temp_c, new_feed_value, should_send)`` for one head."""
        addr = normalize_address(dev.id)
        feed = self._sensor_feeds.setdefault(addr, _HeadSensorFeed())
        min_iv, keep_alive = self._sensor_cadence(dev)

        if feed.sent_at is not None and (now - feed.sent_at) < min_iv:
            return None, None, False

        last_seen = self._sensor_last_seen.get(normalize_address(sensor_addr))
        sensor_fresh = (
            sensor is not None
            and sensor.online
            and sensor.temperature is not None
            and last_seen is not None
            and (now - last_seen) < self._silence_timeout_s
        )
        if not sensor_fresh:
            if feed.value is None:
                return None, None, False
            return SENSOR_DISABLED_C, None, True

        assert sensor is not None and sensor.temperature is not None
        temp = float(sensor.temperature)
        due = (
            feed.value is None
            or feed.sent_at is None
            or abs(temp - feed.value) >= SENSOR_DELTA_C - 1e-9
            or (now - feed.sent_at) >= keep_alive
        )
        if not due:
            return None, None, False
        return temp, temp, True

    def _planned_load_mean(
        self,
        room: CoordinatorRoom,
        members_by_norm: dict[str, DanfossDevice],
        now: float,
    ) -> int | None:
        """Return new ``load_room_mean`` if due for ``room``, else ``None`` (§5.6).

        Mean of the valid, recent estimates of the online heads; the others are left out. A room
        where a head does not have load balancing on is not balanced (an offline head that never
        reported the setting does not count). With fewer than two usable estimates nothing is sent:
        per the catalogue, the heads go back to normal mode after 90 min without a mean.
        """
        if len(room.members) < 2:
            return None
        loads: list[int] = []
        for addr in room.members:
            dev = members_by_norm.get(normalize_address(addr))
            if dev is None:
                continue
            if dev.load_balancing_enable is False:
                return None
            if not dev.online:
                continue
            if dev.load_balancing_enable is not True:
                return None
            seen_at = self._load_last_seen.get(normalize_address(addr))
            if (
                dev.load_estimate is not None
                and dev.load_estimate >= LOAD_ESTIMATE_MIN_VALID
                and seen_at is not None
                and (now - seen_at) <= LOAD_ESTIMATE_MAX_AGE_S
            ):
                loads.append(dev.load_estimate)

        if len(loads) < 2:
            return None

        mean_load = int(round(sum(loads) / len(loads)))
        state = self._load_feeds.setdefault(room.room_id, _RoomLoadFeed())
        due = (
            state.last_mean is None
            or state.sent_at is None
            or abs(mean_load - state.last_mean) >= LOAD_MEAN_DELTA
            or (now - state.sent_at) >= LOAD_MEAN_REFRESH_S
        )
        return mean_load if due else None

    def evaluate_room(
        self,
        room: CoordinatorRoom,
        members: Sequence[DanfossDevice],
        sensor: DanfossDevice | None,
        *,
        feed_external_sensor: bool,
        feed_load_mean: bool,
        now: float,
    ) -> list[tuple[DanfossDevice, dict[str, Any]]]:
        """Compute coalesced ``/set`` payloads for ``room`` respecting the 5-min radio floor."""
        by_norm = {normalize_address(d.id): d for d in members}
        online_members = [
            by_norm[normalize_address(a)]
            for a in room.members
            if normalize_address(a) in by_norm and by_norm[normalize_address(a)].online
        ]
        if not online_members:
            return []

        want_load: int | None = None
        if feed_load_mean:
            want_load = self._planned_load_mean(room, by_norm, now)

        writes: list[tuple[DanfossDevice, dict[str, Any]]] = []
        load_sent_to: list[str] = []

        for dev in online_members:
            addr = normalize_address(dev.id)
            last_write = self._last_head_write.get(addr)
            if last_write is not None and (now - last_write) < self._min_interval_s:
                continue

            kwargs: dict[str, Any] = {}
            sensor_new_val: float | None = None
            send_sensor = False

            if feed_external_sensor and room.sensor:
                temp_c, sensor_new_val, send_sensor = self._planned_sensor_temp(
                    dev, sensor, room.sensor, now
                )
                if send_sensor and temp_c is not None:
                    kwargs["external_sensor_temp_c"] = temp_c

            if want_load is not None:
                kwargs["load_room_mean"] = want_load

            if not kwargs:
                continue

            payload = encode_z2m_set_command(**kwargs)
            writes.append((dev, payload))
            self._last_head_write[addr] = now
            if send_sensor:
                self._sensor_feeds[addr] = _HeadSensorFeed(value=sensor_new_val, sent_at=now)
            if want_load is not None:
                load_sent_to.append(addr)

        if want_load is not None and load_sent_to:
            lf = self._load_feeds.setdefault(room.room_id, _RoomLoadFeed())
            lf.last_mean = want_load
            lf.sent_at = now
            lf.active_members.update(load_sent_to)

        return writes

    def stop_load_mean_writes(
        self,
        rooms: Sequence[CoordinatorRoom],
        fleet: dict[str, DanfossDevice],
        armed_rooms: frozenset[str],
    ) -> list[tuple[DanfossDevice, dict[str, Any]]]:
        """Write ``load_room_mean = -8000`` on clean stop to active armed heads (§5.6)."""
        writes: list[tuple[DanfossDevice, dict[str, Any]]] = []
        for room in rooms:
            if room.room_id not in armed_rooms:
                continue
            lf = self._load_feeds.get(room.room_id)
            if lf is None or lf.last_mean is None or not lf.active_members:
                continue
            for addr in room.members:
                norm = normalize_address(addr)
                if norm not in lf.active_members:
                    continue
                dev = fleet.get(norm)
                if dev is not None and dev.online:
                    writes.append((dev, encode_z2m_set_command(load_room_mean=LOAD_DISABLED_RAW)))
            lf.last_mean = None
            lf.active_members.clear()
        return writes


@dataclass
class _HeadReconcileState:
    attempts: int = 0
    last_attempt_at: float | None = None
    exhausted: bool = False


class ReconcileTracker:
    """Tracks Stage 5 drift reconciliation (<= 1/hour, <= 3 consecutive attempts, §5.5)."""

    def __init__(
        self,
        *,
        cooldown_s: float = RECONCILE_COOLDOWN_S,
        max_attempts: int = RECONCILE_MAX_ATTEMPTS,
    ) -> None:
        self._cooldown_s = cooldown_s
        self._max_attempts = max_attempts
        self._states: dict[tuple[str, str], _HeadReconcileState] = {}

    def reset_room(self, room_id: str) -> None:
        for key in [k for k in self._states if k[0] == room_id]:
            self._states.pop(key, None)

    def blocked_members(self, room: CoordinatorRoom) -> list[str]:
        return [
            addr
            for addr in room.members
            if (st := self._states.get((room.room_id, normalize_address(addr)))) is not None
            and st.exhausted
        ]

    def evaluate_room(
        self,
        room: CoordinatorRoom,
        members: Sequence[DanfossDevice],
        *,
        now: float,
        wall_now: datetime | None = None,
    ) -> list[tuple[DanfossDevice, dict[str, Any]]]:
        if not room.desired:
            self.reset_room(room.room_id)
            return []

        by_norm = {normalize_address(d.id): d for d in members}
        writes: list[tuple[DanfossDevice, dict[str, Any]]] = []
        in_grace = within_schedule_transition_grace(room, now=wall_now)

        for addr in room.members:
            norm = normalize_address(addr)
            dev = by_norm.get(norm)
            if dev is None or not dev.online:
                continue

            drifts = member_drift_keys(room, dev, now=wall_now)
            if room.schedule is None and "preheat" in drifts:
                # ``preheat`` is a programming mode: written now, it would start whatever schedule
                # the head holds (the factory one on a new head). ``set-schedule`` applies it.
                drifts.remove("preheat")
            key = (room.room_id, norm)
            if not drifts:
                self._states.pop(key, None)
                continue
            if in_grace and "scheduled_setpoint" in drifts:
                drifts = [d for d in drifts if d != "scheduled_setpoint"]
                if not drifts:
                    continue

            state = self._states.setdefault(key, _HeadReconcileState())
            if state.exhausted:
                continue
            if (
                state.last_attempt_at is not None
                and (now - state.last_attempt_at) < self._cooldown_s
            ):
                continue
            if state.attempts >= self._max_attempts:
                state.exhausted = True
                continue

            payload = _build_reconcile_payload(room, drifts, wall_now=wall_now)
            if not payload:
                continue
            state.attempts += 1
            state.last_attempt_at = now
            writes.append((dev, payload))

        return writes


def _build_reconcile_payload(
    room: CoordinatorRoom,
    drifts: Sequence[str],
    *,
    wall_now: datetime | None = None,
) -> dict[str, Any]:
    """Build one ``/set`` payload for the drifting keys in ``room.desired``."""
    kwargs: dict[str, Any] = {}
    desired = room.desired
    if "setpoint" in drifts:
        kwargs["setpoint"] = float(desired["setpoint"])
        kwargs["setpoint_scheduled"] = True  # coordinator change (§5.2)
    elif "scheduled_setpoint" in drifts:
        sched_sp = expected_scheduled_setpoint(room, now=wall_now)
        if sched_sp is not None:
            kwargs["setpoint"] = sched_sp
            kwargs["setpoint_scheduled"] = True  # coordinator change (§5.2)
    if "child_lock" in drifts:
        kwargs["child_lock"] = bool(desired["child_lock"])
    if "window_detection" in drifts:
        kwargs["window_detection"] = bool(desired["window_detection"])
    if "min_setpoint" in drifts:
        kwargs["min_setpoint"] = float(desired["min_setpoint"])
    if "max_setpoint" in drifts:
        kwargs["max_setpoint"] = float(desired["max_setpoint"])
    for exercise_key in ("exercise_day", "exercise_time"):
        if exercise_key in drifts:
            kwargs[exercise_key] = desired[exercise_key]
    if "mode" in drifts:
        norm_mode = str(desired["mode"]).strip().lower()
        if norm_mode == "schedule":
            kwargs["preheat"] = bool(desired.get("preheat", False))
            # If also drifting on mode, encode_z2m_set_command handles programming_operation_mode.
        else:
            payload = encode_z2m_set_command(**kwargs) if kwargs else {}
            payload["programming_operation_mode"] = "setpoint"
            return payload
    elif "preheat" in drifts:
        kwargs["preheat"] = bool(desired["preheat"])
    return encode_z2m_set_command(**kwargs) if kwargs else {}


@dataclass
class _DrivenHead:
    """A head we wrote ``window_open_external`` to (or are about to), until it reads back clear."""

    wanted: bool
    written: bool = False  # at least once, in either direction
    # Its own detection was open when it was cleared: no source until that one ends (anti-loop).
    was_open: bool = False
    done: bool = False  # reported open once for this opening: not sent again
    # The write of the current ``wanted``:
    attempts: int = 0
    next_at: float | None = None  # None: now
    sent_at: float | None = None
    matched_before: bool = False
    reported_at: float | None = None  # last window report since that write

    def want(self, wanted: bool) -> None:
        self.wanted = wanted
        self.done = False
        self.attempts = 0
        self.next_at = self.sent_at = self.reported_at = None

    def sent(self, *, now: float, matched_before: bool) -> None:
        delay = WINDOW_RETRY_DELAYS_S[min(self.attempts, len(WINDOW_RETRY_DELAYS_S) - 1)]
        self.written = True
        self.attempts += 1
        self.next_at = now + delay
        self.sent_at = now
        self.matched_before = matched_before
        self.reported_at = None

    def confirmed(self, dev: DanfossDevice) -> bool:
        """A report received after the write shows the wanted state."""
        if self.sent_at is None or self.reported_at is None or not dev.online:
            return False
        if self.matched_before and self.reported_at - self.sent_at < WINDOW_ECHO_S:
            return False  # may only be what Zigbee2MQTT remembered, sent again with the write
        return _window_matches(dev, self.wanted)


def _window_matches(dev: DanfossDevice, wanted: bool) -> bool:
    if wanted:
        # ``open`` is the head's own detection, not an answer to us.
        return dev.window_open is True and dev.window_open_internal != "open"
    return dev.window_open is False


def _own_window_open(dev: DanfossDevice | None) -> bool:
    """Open, and not only because it was told so."""
    return (
        dev is not None and dev.window_open is True and dev.window_open_internal != "external_open"
    )


@dataclass
class _RoomWindowState:
    started_at: float | None = None
    since: str | None = None  # ``started_at`` on the wall clock, for the store
    expired: bool = False
    heads: dict[str, _DrivenHead] = field(default_factory=dict)
    sources: set[str] = field(default_factory=set)
    # Sources known from the store only: they have reported nothing since the restart.
    remembered: set[str] = field(default_factory=set)
    # Sources still silent when the cap was reached. They block nothing, but one that reports open
    # without having closed is still in that opening: it does not start another.
    spent: set[str] = field(default_factory=set)


class WindowPropagationTracker:
    """Tracks Stage 7 cross-room open-window propagation (``window_open_external``, §5.7).

    :meth:`update_room` decides, :meth:`due_writes` gives what to send now. Between the two the
    caller stores :meth:`record`, so that no head is told "open" without a trace on disk.
    """

    def __init__(self, *, max_duration_s: float = WINDOW_OPEN_MAX_DURATION_S) -> None:
        self._max_duration_s = max_duration_s
        self._rooms: dict[str, _RoomWindowState] = {}

    def drop_room(self, room_id: str) -> None:
        self._rooms.pop(room_id, None)

    def record(self, room_id: str) -> RoomWindow | None:
        """What a restart must know of ``room_id``; ``None`` when nothing is driven."""
        state = self._rooms.get(room_id)
        # An opening that reached the cap is kept until it ends: a restart must not start it again.
        if state is None or not (state.heads or state.expired or state.spent):
            return None
        return RoomWindow(
            state.since,
            tuple(sorted(state.sources)),
            tuple(state.heads),
            shown=tuple(addr for addr, head in state.heads.items() if head.done),
            spent=tuple(sorted(state.spent)),
        )

    def restore(self, room_id: str, window: RoomWindow, *, now: float, wall: datetime) -> None:
        """Take over the heads driven before a restart."""
        state = _RoomWindowState(spent=set(window.spent))
        if window.since is not None:
            since = parse_iso_datetime(window.since, default_tz=wall.tzinfo)
            state.started_at = now - max(0.0, (wall - since).total_seconds())
            state.since = window.since
            state.remembered = set(window.sources)
        for addr in window.heads:
            # A source that is also driven was being cleared: it must still count as a source.
            head = state.heads[addr] = _DrivenHead(wanted=addr not in window.sources)
            # As if just written: a head still wanted open is not written again at once.
            head.sent(now=now, matched_before=False)
            head.done = addr in window.shown
        self._rooms[room_id] = state

    def note_report(self, head_addr: str, now: float) -> None:
        """Record that a head's state message carried its window state (even unchanged)."""
        addr = normalize_address(head_addr)
        for state in self._rooms.values():
            if addr in state.heads:
                state.heads[addr].reported_at = now

    def update_room(
        self,
        room: CoordinatorRoom,
        members: Sequence[DanfossDevice],
        *,
        now: float,
        wall: datetime,
    ) -> None:
        by_norm = {normalize_address(d.id): d for d in members}
        state = self._rooms.setdefault(room.room_id, _RoomWindowState())
        addresses = [normalize_address(a) for a in room.members]

        for norm, head in list(state.heads.items()):
            if norm not in addresses:
                del state.heads[norm]  # out of the room: no longer ours to write
                continue
            dev = by_norm.get(norm)
            if dev is None:
                continue
            if not _own_window_open(dev):
                head.was_open = False
            if head.confirmed(dev):
                if head.wanted:
                    head.done = True
                else:
                    del state.heads[norm]

        # A head missing while others are known has left Zigbee2MQTT (the list comes as a whole).
        here = {norm for norm in addresses if norm in by_norm or not by_norm}
        state.spent = {
            norm
            for norm in state.spent & here
            if (dev := by_norm.get(norm)) is None
            or dev.window_open is None
            or _own_window_open(dev)
        }
        # A source from before the restart still counts while it is silent, until the cap.
        state.remembered = {
            norm
            for norm in (state.remembered & here) - state.spent
            if (dev := by_norm.get(norm)) is None or (dev.online and dev.window_open is None)
        }
        reporting = {
            norm
            for norm in addresses
            if (dev := by_norm.get(norm)) is not None
            and dev.online
            and _own_window_open(dev)
            and self._may_be_source(state.heads.get(norm), dev)
        }
        if state.started_at is not None and now - state.started_at >= self._max_duration_s:
            state.expired = True
            state.spent |= state.remembered
            state.remembered = set()
        state.sources = reporting | state.remembered

        if not state.sources:
            state.started_at = state.since = None
            state.expired = False
        elif state.started_at is None:
            state.started_at = now
            state.since = wall.isoformat(timespec="seconds")
        if state.sources and state.sources <= state.spent:
            state.expired = True

        if not state.sources or state.expired:
            for norm, head in list(state.heads.items()):
                if not head.written:
                    del state.heads[norm]
                elif head.wanted:
                    head.want(False)
                    head.was_open = _own_window_open(by_norm.get(norm))
            return
        if not reporting:
            return

        for norm in addresses:
            dev = by_norm.get(norm)
            if norm in reporting or dev is None:
                continue
            driven = state.heads.get(norm)
            if driven is not None:
                if not driven.wanted:
                    driven.want(True)
            elif dev.online and dev.window_open_internal != "external_open":
                # One already in ``external_open`` is driven by somebody else: never ours to clear.
                state.heads[norm] = _DrivenHead(wanted=True)

    @staticmethod
    def _may_be_source(head: _DrivenHead | None, dev: DanfossDevice) -> bool:
        if head is None:
            return True
        # Cleared, closed since, and now open by its own detection.
        return not head.wanted and not head.was_open and dev.window_open_internal == "open"

    def due_writes(
        self,
        room_id: str,
        members: Sequence[DanfossDevice],
        *,
        now: float,
        may_open: bool = True,
        limit: int | None = None,
    ) -> list[tuple[DanfossDevice, dict[str, Any]]]:
        """The writes to send now, at most ``limit``. Those returned count as sent, no others."""
        state = self._rooms.get(room_id)
        if state is None:
            return []
        # "Open" needs a head that reports it now, not one remembered from before a restart.
        may_open = may_open and bool(state.sources - state.remembered)
        by_norm = {normalize_address(d.id): d for d in members}
        writes: list[tuple[DanfossDevice, dict[str, Any]]] = []
        for norm, head in state.heads.items():
            dev = by_norm.get(norm)
            if dev is None or head.done or (head.wanted and not may_open):
                continue
            if not dev.online:
                if head.sent_at is not None and head.next_at is not None:
                    # Tried as soon as it is back, but never twice within the shortest delay.
                    head.next_at = min(head.next_at, head.sent_at + WINDOW_RETRY_DELAYS_S[0])
                continue
            if head.next_at is not None and now < head.next_at:
                continue
            if head.sent_at is not None and (
                # Its own detection holds it: nothing to gain, and nothing proved, until it closes.
                dev.window_open_internal == "open"
                # May never show it, by its mode: one try for each opening.
                or (head.wanted and dev.radiator_covered is True)
            ):
                continue
            if limit is not None and len(writes) >= limit:
                break
            writes.append((dev, encode_z2m_set_command(window_open_external=head.wanted)))
            head.sent(now=now, matched_before=_window_matches(dev, head.wanted))
        return writes
