"""Standalone room coordinator daemon (``docs/z2m-cloud-parity.md`` §5–§7).

A sibling of ``danfoss2mqtt`` for heads paired to a **Zigbee2MQTT** coordinator with no Danfoss
gateway and no cloud. It subscribes to the Zigbee2MQTT prefix (read only unless explicitly armed),
keeps its own room & holiday store (:mod:`pydanfoss_cloud.room_store`), and publishes **under its
own prefix** — never inside Zigbee2MQTT's namespace:

- ``<base>/bridge/state`` (retained, last-will ``offline``),
- ``<base>/bridge/rooms`` (retained): the aggregated room objects + ``desired`` / ``drift`` (§5.1),
- ``<base>/bridge/holidays`` (retained): coordinator-managed holiday entries (§5.4); their edges
  are followed until each head is read back (``docs/holiday-transitions.md``),
- ``<base>/bridge/heat_demand`` (retained): rooms calling for heat (§5.7),
- ``<base>/bridge/relay_shadow`` (retained): boiler relay shadow mode, read only
  (:mod:`pydanfoss_cloud.relay_shadow`, ``docs/relay-shadow.md``),
- ``<base>/bridge/relays`` (retained): boiler relays paired to Zigbee2MQTT (``relays_z2m``), their
  shadow decision and drive status (:mod:`pydanfoss_cloud.relay_z2m`,
  :mod:`pydanfoss_cloud.relay_drive`, ``docs/relay-zigbee2mqtt.md``),
- ``<base>/bridge/holds`` (retained, once used): bounded room holds and their returns
  (:mod:`pydanfoss_cloud.room_hold`, ``docs/room-hold.md``),
- ``<base>/bridge/request/<action>`` -> ``<base>/bridge/response/<action>``.

**All write stages are closed by default** (§7, project rule):
- No head receives any ``/set`` unless its ``room_id`` is armed: listed in ``armed_rooms`` (empty
  by default) or, only when ``allow_runtime_arming`` is set (off by default), armed at run time by
  ``room/arm`` and persisted in the store. ``room/disarm`` takes a runtime arming back.
- No boiler relay receives any ``/set`` unless ``relay_drive`` is on **and** the relay's own
  ``drive`` flag is set in ``relays_z2m`` (both off by default).
- Autonomous / reactive loops (Stage 3 sensor feed, Stage 5 reconciliation, Stage 6 load mean,
  Stage 7 holidays & open-window propagation) additionally require their own opt-in flag
  (all ``False`` by default).
- ``room/hold`` additionally requires ``enable_holds`` (``False`` by default). Turning it off
  refuses new holds and returns the rooms still held.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import logging
import os
import signal
import threading
import time
from collections import Counter, OrderedDict
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path
from typing import Any

from .bridge_daemon import (
    AVAIL_OFFLINE,
    AVAIL_ONLINE,
    MqttTransport,
    PahoMqttTransport,
)
from .decode import DanfossDevice
from .relay_drive import DriveSettings, RelayDriver, parse_fail_state
from .relay_shadow import (
    DEFAULT_INPUT_STALE_S,
    DEFAULT_LAG_TOLERANCE_S,
    DEFAULT_PUBLISH_INTERVAL_S,
    DEFAULT_RELAY_SHADOW_SOURCE,
    DEFAULT_RULES,
    RelayRule,
    RelayShadow,
    parse_rules,
)
from .relay_z2m import (
    DEFAULT_DRIVE_RULE,
    DEFAULT_Z2M_INPUT_STALE_S,
    DRIVE_RULE_NAME,
    StoreRoom,
    Z2mRelayConfig,
    Z2mRelayShadow,
    parse_z2m_relays,
)
from .room_control import (
    RECONCILE_COOLDOWN_S,
    RECONCILE_MAX_ATTEMPTS,
    SENSOR_SILENCE_TIMEOUT_S,
    TELEMETRY_MIN_INTERVAL_S,
    WINDOW_OPEN_MAX_DURATION_S,
    ReconcileTracker,
    RoomTelemetryTracker,
    WindowPropagationTracker,
)
from .room_hold import (
    DEFAULT_HOLD_MAX_DURATION_S,
    HOLD_HEADS_PER_PASS,
    HeadWrite,
    HoldTracker,
    build_hold_view,
    is_expired,
    return_first,
    return_target,
    transition_target,
    without_held_keys,
)
from .room_store import (
    CoordinatorHoliday,
    CoordinatorRoom,
    RoomHold,
    RoomStore,
    RoomStoreError,
    RoomTransition,
    normalize_address,
)
from .room_view import (
    DEFAULT_HEAT_DEMAND_VALID_S,
    build_heat_demand,
    build_holidays_view,
    build_room_view,
    member_drift_keys,
)
from .schedule import DAYS, Schedule
from .schedule_watch import (
    ANNOUNCE_EVENTS,
    REASON_ANNOUNCE,
    REASON_ONLINE,
    DaySteps,
    ScheduleWatch,
    day_steps,
)
from .write_job import (
    HEAD_APPLIED,
    HEAD_MISMATCH,
    HEAD_UNREACHABLE,
    ROOM_SETTING_KEYS,
    Z2M_SCHEDULE_DAY_NAMES,
    HeadWriteResult,
    HolidayValidationError,
    ScheduleWriteValidationError,
    SetpointValidationError,
    SettingsValidationError,
    _job_status,
    build_z2m_schedule_payloads,
    day_text,
    day_write_payload,
    exposes_day_writes,
    parse_iso_datetime,
    recompute_status,
    run_head_write_loop,
    run_setpoint_job,
    validate_holiday,
    validate_room_settings,
    validate_setpoint,
    validate_step_setpoint,
)
from .z2m_contract import decode_z2m_descriptor, decode_z2m_state, encode_z2m_set_command

_LOGGER = logging.getLogger(__name__)

DEFAULT_SOURCE_PREFIX = "zigbee2mqtt"
DEFAULT_BASE_TOPIC = "danfoss-rooms"

# Room request actions; every one mutates the STORE only, never a head.
_ROOM_STORE_ACTIONS = frozenset(
    {
        "room/create",
        "room/rename",
        "room/set-members",
        "room/set-sensor",
        "room/set-home",
        "room/delete",
        "room/arm",
        "room/disarm",
    }
)

_SETPOINT_ACTION = "room/set-setpoint"
_SCHEDULE_SET_ACTIONS = frozenset({"room/set-schedule", "set_schedule"})
_SCHEDULE_GET_ACTIONS = frozenset({"room/get-schedule", "get_schedule"})
_SCHEDULE_RESTORE_ACTIONS = frozenset({"room/restore-schedule", "restore_schedule"})
_COMFORT_SETBACK_ACTIONS = frozenset({"room/set-comfort-setback", "room/set-setpoints"})
_MODE_ACTION = "room/set-mode"
_HOLD_ACTION = "room/hold"
_RELEASE_HOLD_ACTION = "room/release-hold"
_HOLD_ACTIONS = frozenset({_HOLD_ACTION, _RELEASE_HOLD_ACTION})
_SETTINGS_ACTION = "room/set-settings"
# Response topic of the one-off job that sends a new room's settings (site defaults) to its heads.
_APPLY_DEFAULTS_ACTION = "room/apply-defaults"

DEFAULT_SETPOINT_TIMEOUT_S = 30.0
DEFAULT_SETPOINT_RETRIES = 2
DEFAULT_TICK_INTERVAL_S = 15.0
_SETPOINT_MATCH_C = 0.1
_DEFAULT_COMFORT_C = 21.0
_DEFAULT_SETBACK_C = 17.0
_DEFAULT_PAUSE_C = 15.0
_VALID_MODES = frozenset({"schedule", "manual", "pause"})
# Idempotent requests: a ``transaction`` already handled is answered again from this bounded
# window (QoS 1 redelivery after a reconnect) instead of being applied a second time.
TRANSACTION_CACHE_MAX = 256
# Wait for the previous run's retained ``bridge/schedule_watch`` before publishing over it.
SCHEDULE_WATCH_RESTORE_S = 30.0
TRANSACTION_CACHE_TTL_S = 600.0
_DUPLICATE = object()


def _as_text(raw: str | bytes) -> str:
    return raw.decode("utf-8") if isinstance(raw, bytes) else raw


def _default_wall_clock() -> datetime:
    return datetime.now().astimezone()


def _extract_room_id(payload: Mapping[str, Any]) -> str:
    rid = str(payload.get("room_id") or "").strip()
    if rid:
        return rid
    target = payload.get("target")
    if isinstance(target, Mapping) and target.get("type") == "room":
        rid = str(target.get("id") or "").strip()
        if rid:
            return rid
    raise RoomStoreError("room_id is required")


def _extract_room_ids(payload: Mapping[str, Any]) -> list[str]:
    """``room_ids`` (a list, for a batch) or a single ``room_id`` / ``target``."""
    raw = payload.get("room_ids")
    if raw is not None:
        if not isinstance(raw, list) or not raw:
            raise RoomStoreError("room_ids must be a non-empty list")
        return [str(r).strip() for r in raw if str(r).strip()]
    return [_extract_room_id(payload)]


def _extract_home_id(payload: Mapping[str, Any]) -> str | None:
    """``home_id`` of a ``room/set-home`` request; an explicit ``null`` clears it.

    A missing or blank value is refused, so an incomplete request never clears a home.
    """
    if "home_id" not in payload:
        raise RoomStoreError("home_id is required (null clears it)")
    raw = payload["home_id"]
    if raw is None:
        return None
    if isinstance(raw, bool) or not isinstance(raw, (str, int)) or not str(raw).strip():
        raise RoomStoreError("home_id must be a non-empty string, or null")
    return str(raw).strip()


def _extract_home_name(payload: Mapping[str, Any]) -> str | None:
    """Optional ``home_name`` of a request; it needs a ``home_id`` to name."""
    raw = payload.get("home_name")
    if raw is None:
        return None
    if not isinstance(raw, str) or not raw.strip():
        raise RoomStoreError("home_name must be a non-empty string")
    if payload.get("home_id") is None:
        raise RoomStoreError("home_name needs a home_id")
    return raw.strip()


def validate_default_room_settings(value: Any) -> dict[str, Any]:
    """Validate the site's ``default_room_settings`` template (empty = no template).

    Same keys and rules as ``room/set-settings`` (:data:`~.write_job.ROOM_SETTING_KEYS`). Raises
    :class:`ValueError` with a clear message, so a bad option stops the coordinator at start.
    """
    if value in (None, "", {}):
        return {}
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError as err:
            raise ValueError(f"default_room_settings: invalid JSON: {err}") from err
    if not isinstance(value, Mapping):
        raise ValueError("default_room_settings must be an object")
    if not value:
        return {}
    try:
        return validate_room_settings(value, [])
    except SettingsValidationError as err:
        raise ValueError(f"default_room_settings: {err}") from err


class _RequestClosed(RoomStoreError):
    """A request refused because its feature gate is closed (answered with ``status: closed``)."""


class _ReconnectCountingTransport(PahoMqttTransport):
    """Paho transport that counts successful (re)connections in ``connect_generation``.

    A broker outage usually lasts less than a tick (paho reconnects after 2 s), so polling
    ``connected`` would miss it; the coordinator compares this counter at each tick instead.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.connect_generation = 0

    def _on_connect(self, client: Any, _userdata: Any, _flags: Any, rc: int) -> None:
        super()._on_connect(client, _userdata, _flags, rc)
        if rc == 0:
            self.connect_generation += 1

    def _on_message(self, client: Any, userdata: Any, msg: Any) -> None:
        """Drop hold requests replayed by the broker: each restart would apply them again."""
        topic = str(getattr(msg, "topic", ""))
        prefix = f"{self._base}/bridge/request/"
        if getattr(msg, "retain", False) and topic.removeprefix(prefix) in _HOLD_ACTIONS:
            _LOGGER.warning("room coordinator: retained request %s ignored", topic)
            return
        super()._on_message(client, userdata, msg)


class RoomCoordinator:
    """Room coordinator over a Zigbee2MQTT prefix, transport-agnostic (testable).

    Inject any :class:`~pydanfoss_cloud.bridge_daemon.MqttTransport`; the daemon publishes and
    subscribes through it and never touches the network directly.
    """

    def __init__(
        self,
        transport: MqttTransport,
        store: RoomStore,
        *,
        source_prefix: str = DEFAULT_SOURCE_PREFIX,
        base_topic: str = DEFAULT_BASE_TOPIC,
        heat_demand_valid_s: int = DEFAULT_HEAT_DEMAND_VALID_S,
        armed_rooms: tuple[str, ...] = (),
        allow_runtime_arming: bool = False,
        default_room_settings: Mapping[str, Any] | None = None,
        setpoint_timeout_s: float = DEFAULT_SETPOINT_TIMEOUT_S,
        setpoint_retries: int = DEFAULT_SETPOINT_RETRIES,
        feed_external_sensor: bool = False,
        mode_change_keeps_schedule: bool = False,
        reconcile_drift: bool = False,
        reconcile_cooldown_s: float = RECONCILE_COOLDOWN_S,
        reconcile_max_attempts: int = RECONCILE_MAX_ATTEMPTS,
        feed_load_mean: bool = False,
        enable_holidays: bool = False,
        enable_holds: bool = False,
        hold_max_duration_s: float = DEFAULT_HOLD_MAX_DURATION_S,
        propagate_window_open: bool = False,
        window_open_max_duration_s: float = WINDOW_OPEN_MAX_DURATION_S,
        detect_schedule_loss: bool = False,
        verify_schedule_writes: bool = False,
        schedule_day_writes: bool = False,
        telemetry_min_interval_s: float = TELEMETRY_MIN_INTERVAL_S,
        sensor_silence_timeout_s: float = SENSOR_SILENCE_TIMEOUT_S,
        tick_interval_s: float = DEFAULT_TICK_INTERVAL_S,
        max_writes_per_tick: int = 0,
        relay_shadow: bool = True,
        relay_shadow_source: str = DEFAULT_RELAY_SHADOW_SOURCE,
        relay_shadow_rules: Sequence[RelayRule] = DEFAULT_RULES,
        relay_shadow_input_stale_s: float = DEFAULT_INPUT_STALE_S,
        relay_shadow_lag_tolerance_s: float = DEFAULT_LAG_TOLERANCE_S,
        relay_shadow_publish_interval_s: float = DEFAULT_PUBLISH_INTERVAL_S,
        relays_z2m: Sequence[Z2mRelayConfig] = (),
        relay_z2m_input_stale_s: float = DEFAULT_Z2M_INPUT_STALE_S,
        relay_drive: bool = False,
        relay_drive_rule: RelayRule = DEFAULT_DRIVE_RULE,
        relay_drive_settings: DriveSettings | None = None,
        monotonic_fn: Callable[[], float] | None = None,
        wall_clock_fn: Callable[[], datetime] | None = None,
    ) -> None:
        self._tx = transport
        self._store = store
        self._source = source_prefix.rstrip("/") or DEFAULT_SOURCE_PREFIX
        self._base = base_topic.rstrip("/") or DEFAULT_BASE_TOPIC
        if self._source == self._base:
            raise ValueError(
                "the coordinator must publish under a prefix different from the source"
            )
        self._valid = heat_demand_valid_s
        # CLOSED BY DEFAULT (§7, project rule): empty ``armed_rooms`` means no room is written.
        self._option_armed = frozenset(r for r in armed_rooms if r)
        # Runtime arming (``room/arm``), CLOSED BY DEFAULT: when off, rooms armed at run time and
        # persisted in the store are ignored, so turning the option off closes them all again.
        self._allow_runtime_arming = allow_runtime_arming
        # Site template merged into a new room's ``desired`` at ``room/create`` (empty = none).
        self._default_room_settings = validate_default_room_settings(default_room_settings)
        self._setpoint_timeout_s = setpoint_timeout_s
        self._setpoint_retries = setpoint_retries

        # Stage 3–7 feature gates (all False by default).
        self._feed_external_sensor = feed_external_sensor
        self._mode_change_keeps_schedule = mode_change_keeps_schedule
        self._reconcile_drift = reconcile_drift
        self._feed_load_mean = feed_load_mean
        self._enable_holidays = enable_holidays
        self._propagate_window_open = propagate_window_open
        # Schedule loss detection and check after a write: both read heads (``/get``), never
        # write one. Off by default.
        self._verify_schedule_writes = verify_schedule_writes
        self._schedule_watch = (
            ScheduleWatch(detect_loss=detect_schedule_loss, verify_writes=verify_schedule_writes)
            if detect_schedule_loss or verify_schedule_writes
            else None
        )
        # Write ``schedule_<day>`` (kept by Zigbee2MQTT until the head wakes) instead of
        # ``weekly_schedule`` (dropped on failure), on the heads that expose it. Off by default.
        self._schedule_day_writes = schedule_day_writes
        self._day_write_heads: set[str] = set()
        self._schedule_watch_restored = False
        self._schedule_watch_publish_from: float | None = None
        # Rooms with a schedule job running: heads not written yet differ from the store.
        self._schedule_jobs: Counter[str] = Counter()

        self._tick_interval_s = tick_interval_s
        self._max_writes_per_tick = max(0, int(max_writes_per_tick))
        self._now = monotonic_fn or time.monotonic
        self._wall_now = wall_clock_fn or _default_wall_clock

        self._telemetry = RoomTelemetryTracker(
            telemetry_min_interval_s=telemetry_min_interval_s,
            sensor_silence_timeout_s=sensor_silence_timeout_s,
        )
        self._reconcile = ReconcileTracker(
            cooldown_s=reconcile_cooldown_s,
            max_attempts=reconcile_max_attempts,
        )
        # Bounded holds: ``_hold_pass`` serializes a decision and its writes, so that a return can
        # never be overtaken by the pose decided before it. Always taken BEFORE ``_lock``.
        self._enable_holds = enable_holds
        self._hold_max_duration_s = hold_max_duration_s
        if not 0 < hold_max_duration_s < float("inf"):
            raise ValueError("hold_max_duration_s must be a positive number of seconds")
        self._holds = HoldTracker(keeps_schedule=mode_change_keeps_schedule)
        self._hold_generation: int | None = None
        self._hold_pass = threading.RLock()
        self._hold_warned: set[str] = set()
        # Rooms whose holiday edge was just decided, until it is stored.
        self._edges_begun: list[str] = []
        self._windows = WindowPropagationTracker(max_duration_s=window_open_max_duration_s)
        self._window_unsaved: set[str] = set()  # rooms whose failed save is already logged

        # Boiler relay SHADOW MODE (read only, on by default: it only reads the local broker). Its
        # devices live in the shadow's own copy, never in ``_fleet``, so a cloud head or relay read
        # here can never become the target of ``_publish_payload``. Its only output is
        # ``<base>/bridge/relay_shadow``; it has no write path at all.
        self._shadow: RelayShadow | None = None
        self._shadow_source = relay_shadow_source.rstrip("/") or DEFAULT_RELAY_SHADOW_SOURCE
        if relay_shadow:
            if self._shadow_source == self._base:
                raise ValueError("the relay shadow source must differ from the coordinator prefix")
            self._shadow = RelayShadow(
                source=self._shadow_source,
                rules=relay_shadow_rules,
                input_stale_s=relay_shadow_input_stale_s,
                lag_tolerance_s=relay_shadow_lag_tolerance_s,
            )
        self._shadow_publish_interval_s = relay_shadow_publish_interval_s
        self._shadow_last_publish: float | None = None
        self._shadow_last_decisions: dict[str, Any] | None = None

        # Boiler relays paired to Zigbee2MQTT (read on the coordinator's own source prefix, heads
        # from the store's rooms). Read only unless the drive stage is armed: the global
        # ``relay_drive`` switch AND the relay's own ``drive`` flag (both off by default).
        self._z2m_relays: Z2mRelayShadow | None = None
        self._drivers: dict[str, RelayDriver] = {}
        self._relay_drive = relay_drive
        self._relays_last_publish: float | None = None
        self._relays_last_key: str | None = None
        # Monotonic time of the last tick: after a reconnection, readings older than it are dropped.
        self._last_tick_mono: float | None = None
        armed_relays = [c.device for c in relays_z2m if c.drive]
        if relay_drive and not armed_relays:
            raise ValueError("relay_drive is on but no relay of relays_z2m has drive: true")
        if relays_z2m:
            if not relay_shadow:
                raise ValueError("relays_z2m needs relay_shadow on (the drive reads its shadow)")
            self._z2m_relays = Z2mRelayShadow(
                relays_z2m,
                source=self._source,
                rules=relay_shadow_rules,
                drive_rule=relay_drive_rule,
                input_stale_s=relay_z2m_input_stale_s,
                lag_tolerance_s=relay_shadow_lag_tolerance_s,
            )
            settings = relay_drive_settings or DriveSettings()
            for cfg in relays_z2m:
                self._drivers[cfg.device] = RelayDriver(
                    armed=bool(relay_drive and cfg.drive), settings=settings
                )

        # Write jobs running: thread -> room.
        self._room_jobs: dict[threading.Thread, str] = {}

        # normalized address -> reported device / friendly mapping / optional schedule_<day>
        self._fleet: dict[str, DanfossDevice] = {}
        self._friendly_to_addr: dict[str, str] = {}
        self._addr_to_friendly: dict[str, str] = {}
        # Last availability per name, for the holds only: a retained one may arrive before
        # ``bridge/devices``, and the head then looks online to everything else.
        self._availability: dict[str, bool] = {}
        self._reported_schedules: dict[str, dict[str, Any]] = {}

        # Single re-entrant lock + condition for state confirmations and thread safety.
        self._lock = threading.RLock()
        self._state_cv = threading.Condition(self._lock)
        self._state_seq: dict[str, int] = {}
        self._write_baseline: dict[str, int] = {}
        self._stopping = threading.Event()
        self._jobs: list[threading.Thread] = []
        self._tick_thread: threading.Thread | None = None

        # Publish on change: last payload sent per retained topic (heat demand without its ``ts``).
        # State and availability messages only mark the views dirty; the tick publishes them, so a
        # busy Zigbee network costs at most one publication per tick (incident of 21/12/2026).
        self._pub_lock = threading.Lock()
        self._published: dict[str, str] = {}
        self._heat_demand_last: float | None = None
        self._was_connected: bool | None = None
        self._connect_generation: int | None = None
        # (action, transaction) -> (monotonic time, payload digest, reply JSON or None if pending)
        self._txn_lock = threading.Lock()
        self._txn: OrderedDict[tuple[str, str], tuple[float, str, str | None]] = OrderedDict()

    @property
    def base_topic(self) -> str:
        return self._base

    @property
    def _armed_rooms(self) -> frozenset[str]:
        """Effective armed set: the ``armed_rooms`` option, plus the runtime armings if allowed."""
        if not self._allow_runtime_arming:
            return self._option_armed
        return self._option_armed | self._store.armed_rooms()

    def _armed_source(self, room_id: str) -> str | None:
        if room_id in self._option_armed:
            return "option"
        if self._allow_runtime_arming and room_id in self._store.armed_rooms():
            return "runtime"
        return None

    # --- lifecycle -----------------------------------------------------------------------------

    def start(self) -> None:
        """Announce online, subscribe to source & request topics, reconcile holidays & publish."""
        self._stopping.clear()
        runtime_armed = sorted(self._store.armed_rooms() - self._option_armed)
        if runtime_armed:
            if self._allow_runtime_arming:
                _LOGGER.info("room coordinator: rooms armed at run time: %s", runtime_armed)
            else:
                _LOGGER.warning(
                    "room coordinator: allow_runtime_arming is off, rooms armed at run time "
                    "stay closed: %s",
                    runtime_armed,
                )
        self._restore_windows()
        self._tx.publish(f"{self._base}/bridge/state", AVAIL_ONLINE, retain=True)
        # Reference for a reconnection seen by the first tick, set before subscribing: without it
        # that tick would forget every input, the retained states just delivered included.
        self._last_tick_mono = self._now()
        self._tx.subscribe(f"{self._source}/#", self._on_source_message)
        if self._shadow is not None and self._shadow_source != self._source:
            self._tx.subscribe(f"{self._shadow_source}/#", self._on_shadow_message)
        # ``#`` (not ``+``): room actions are two segments, e.g. ``bridge/request/room/create``.
        self._tx.subscribe(f"{self._base}/bridge/request/#", self._on_request)
        if self._schedule_watch is not None:
            self._schedule_watch_restored = False
            self._schedule_watch_publish_from = (
                None
                if self._transport_connected() is False
                else self._now() + SCHEDULE_WATCH_RESTORE_S
            )
            self._tx.subscribe(f"{self._base}/bridge/schedule_watch", self._on_schedule_watch)
        if self._enable_holidays:
            wall = self._wall_now()
            with self._lock:
                joins = self._holiday_joins(self._armed_rooms, wall)
            if joins:
                _LOGGER.info(
                    "room coordinator: armed rooms that join a running holiday at this first pass "
                    "(holiday setpoint sent to their heads): %s",
                    joins,
                )
            self._reconcile_holidays(wall)
            self._run_holds(self._now(), wall)
        self._was_connected = self._transport_connected()
        self._connect_generation = self._transport_generation()
        self.republish(force=True)
        if self._tick_interval_s > 0:
            self._tick_thread = threading.Thread(
                target=self._tick_loop,
                name="coordinator-tick",
                daemon=True,
            )
            self._tick_thread.start()

    def _restore_windows(self) -> None:
        """Take over the heads told "open" before a restart, where windows are still propagated.

        Elsewhere they are left as they are and forgotten, as when a room is disarmed: turned on
        again much later, the option could otherwise clear what an automation has set since.
        """
        now, wall = self._now(), self._wall_now()
        with self._lock:
            for room_id, window in self._store.windows().items():
                if self._propagate_window_open and room_id in self._armed_rooms:
                    self._windows.restore(room_id, window, now=now, wall=wall)
                    continue
                try:
                    self._store.set_window(room_id, None)
                except OSError:
                    _LOGGER.exception("room coordinator: open window of %s not dropped", room_id)

    def _window_writes_locked(
        self,
        room: CoordinatorRoom,
        members: Sequence[DanfossDevice],
        *,
        now: float,
        wall: datetime,
        limit: int | None = None,
    ) -> list[tuple[DanfossDevice, dict[str, Any]]]:
        """Stage 7B for one room: decide, save, then give the writes. Caller holds the lock."""
        self._windows.update_room(room, members, now=now, wall=wall)
        saved = True
        try:
            self._store.set_window(room.room_id, self._windows.record(room.room_id))
            self._window_unsaved.discard(room.room_id)
        except OSError:
            # Nothing would clear a head after a restart: none is told "open" until it is stored.
            saved = False
            if room.room_id not in self._window_unsaved:  # tried again at every tick
                self._window_unsaved.add(room.room_id)
                _LOGGER.exception("room coordinator: open window of %s not saved", room.room_id)
        return self._windows.due_writes(room.room_id, members, now=now, may_open=saved, limit=limit)

    def stop(self) -> None:
        """Stop running workers, send -8000 for active load mean (§5.6), clear heat demand."""
        self._stopping.set()
        with self._state_cv:
            self._state_cv.notify_all()
        if self._tick_thread is not None:
            self._tick_thread.join(timeout=2.0)
            self._tick_thread = None
        for thread in list(self._jobs):
            thread.join(timeout=self._setpoint_timeout_s + 1.0)
        if self._feed_load_mean:
            with self._lock:
                stop_writes = self._telemetry.stop_load_mean_writes(
                    self._store.rooms(), self._fleet, self._armed_rooms
                )
            self._publish_writes(stop_writes)
        self._tx.publish(
            f"{self._base}/bridge/heat_demand",
            json.dumps(build_heat_demand({}, valid_for_s=self._valid)),
            retain=True,
        )
        self._tx.publish(f"{self._base}/bridge/state", AVAIL_OFFLINE, retain=True)

    def _tick_loop(self) -> None:
        while not self._stopping.wait(timeout=self._tick_interval_s):
            with contextlib.suppress(Exception):
                self.tick()

    def tick(
        self,
        *,
        now: float | None = None,
        wall_now: datetime | None = None,
    ) -> dict[str, int]:
        """Run one periodic evaluation pass (telemetry, reconciliation, holidays, open-window).

        Public and deterministic so tests can drive time without sleeping.
        """
        mono = self._now() if now is None else now
        wall = self._wall_now() if wall_now is None else wall_now

        telemetry_writes: list[tuple[DanfossDevice, dict[str, Any]]] = []
        reconcile_writes: list[tuple[DanfossDevice, dict[str, Any]]] = []
        window_writes: list[tuple[DanfossDevice, dict[str, Any]]] = []

        # First, and on its own: no fault elsewhere may hold back a room that is owed its return,
        # and ``max_writes_per_tick`` (which drops the excess) never applies to it.
        self._run_holds(mono, wall)

        if self._enable_holidays and self._reconcile_holidays(wall):
            self._run_holds(mono, wall)

        pending_settings: list[tuple[CoordinatorRoom, list[DanfossDevice]]] = []
        with self._lock:
            for room in self._store.rooms():
                if room.room_id not in self._armed_rooms:
                    continue
                members = self._members_of(room.members)
                if self._propagate_window_open:
                    window_writes.extend(
                        self._window_writes_locked(
                            room,
                            members,
                            now=mono,
                            wall=wall,
                            limit=self._max_writes_per_tick - len(window_writes)
                            if self._max_writes_per_tick > 0
                            else None,
                        )
                    )
                held_open = self._store.open_hold(room.room_id) is not None
                if (
                    room.settings_pending
                    and not held_open
                    and room.members
                    and len(members) == len(room.members)
                    and all(dev.online for dev in members)
                ):
                    # Sent once: the flag is cleared before the job, drift is left to Stage 5.
                    pending_settings.append(
                        (self._store.set_settings_pending(room.room_id, False), members)
                    )
                sensor = self._fleet.get(normalize_address(room.sensor)) if room.sensor else None

                if self._feed_external_sensor or self._feed_load_mean:
                    telemetry_writes.extend(
                        self._telemetry.evaluate_room(
                            room,
                            members,
                            sensor,
                            feed_external_sensor=self._feed_external_sensor,
                            feed_load_mean=self._feed_load_mean,
                            now=mono,
                        )
                    )
                if self._reconcile_drift:
                    held = without_held_keys(room) if held_open else room
                    if room.settings_pending:
                        # The one-off job sends these (this tick, or once every member is online).
                        held = replace(
                            held,
                            desired={
                                k: v for k, v in held.desired.items() if k not in ROOM_SETTING_KEYS
                            },
                        )
                    owed = self._store.transition(room.room_id)
                    if owed is not None and not self._transition_blocked_locked(owed):
                        # Already written by the hold pass, more often.
                        members_due = [
                            d
                            for d in members
                            if owed.heads.get(normalize_address(d.id)) not in owed.PENDING
                        ]
                    else:
                        members_due = members
                    reconcile_writes.extend(
                        self._reconcile.evaluate_room(held, members_due, now=mono, wall_now=wall)
                    )

        for room, members in pending_settings:
            self._start_pending_settings_job(room, members)

        # Windows first: they already fit the limit, so a head that owes a clear is never cut.
        all_writes = window_writes + telemetry_writes + reconcile_writes
        if self._max_writes_per_tick > 0:
            all_writes = all_writes[: self._max_writes_per_tick]
        self._publish_writes(all_writes)

        if not self._check_reconnect():
            # Every tick recomputes the views; ``republish`` only sends what changed (plus the heat
            # demand heartbeat). This is where state/availability changes are flushed.
            self.republish()

        self._tick_relay_shadow(mono, wall)
        self._tick_relays_z2m(mono, wall)
        # Last, and on its own: a fault in this optional reading must never hold a boiler relay.
        try:
            self._tick_schedule_watch(mono)
        except Exception:
            _LOGGER.exception("room coordinator: schedule watch failed, next try at the next tick")
        self._last_tick_mono = mono

        return {
            "telemetry_writes": len(telemetry_writes),
            "reconcile_writes": len(reconcile_writes),
            "window_writes": len(window_writes),
        }

    # --- schedule watch: loss, check after a write (reads heads, never writes) ------------------

    def _on_schedule_watch(self, _topic: str, raw: str | bytes) -> None:
        """Take back the previous run's retained view, once (later ones are our own echoes)."""
        with self._lock:
            if self._schedule_watch is None or self._schedule_watch_restored:
                return
            self._schedule_watch_restored = True
            try:
                payload = json.loads(_as_text(raw))
            except (ValueError, UnicodeDecodeError):
                return
            if isinstance(payload, dict):
                self._schedule_watch.restore(payload.get("heads"), now=self._now())
                if self._fleet:  # else done when ``bridge/devices`` arrives
                    self._schedule_watch.keep_only(self._fleet)

    def _signal_schedule_watch(self, addr: str, reason: str) -> None:
        """Caller holds the lock."""
        dev = self._fleet.get(addr)
        if self._schedule_watch is not None and dev is not None and dev.is_head:
            self._schedule_watch.signal(
                addr, reason, now=self._now(), since=self._wall_now().isoformat(timespec="seconds")
            )

    def _ingest_bridge_event(self, raw: str | bytes) -> None:
        try:
            event = json.loads(_as_text(raw))
        except (ValueError, UnicodeDecodeError):
            return
        if not isinstance(event, dict) or event.get("type") not in ANNOUNCE_EVENTS:
            return
        data = event.get("data")
        ieee = data.get("ieee_address") if isinstance(data, dict) else None
        if isinstance(ieee, str) and ieee:
            with self._lock:
                self._signal_schedule_watch(normalize_address(ieee), REASON_ANNOUNCE)

    def _tick_schedule_watch(self, mono: float) -> None:
        """Read at most one suspect head and publish ``bridge/schedule_watch`` on a change."""
        if self._schedule_watch is None:
            return
        if self._transport_connected() is False:
            self._schedule_watch_publish_from = None
            return
        if self._schedule_watch_publish_from is None:
            # Counted from the connection, not from ``start()``: the broker may come up later.
            self._schedule_watch_publish_from = mono + SCHEDULE_WATCH_RESTORE_S
        with self._lock:
            owners: dict[str, CoordinatorRoom] = {}
            readable: set[str] = set()
            expected: dict[str, Mapping[str, DaySteps]] = {}
            for room in self._store.rooms():
                sched = room.schedule
                follows = (
                    room.room_id in self._armed_rooms
                    and isinstance(sched, Mapping)
                    and bool(sched.get("days"))
                    and not self._schedule_jobs[room.room_id]
                    and str(room.desired.get("mode") or "schedule").strip().lower() == "schedule"
                )
                week = self._stored_week(room) if follows and self._verify_schedule_writes else None
                for member in room.members:
                    addr = normalize_address(member)
                    owners[addr] = room
                    dev = self._fleet.get(addr)
                    if follows and dev is not None and dev.online:
                        readable.add(addr)
                        if week is not None:
                            expected[addr] = week
            to_read, faulty = self._schedule_watch.step(readable, now=mono, expected=expected)
            heads = self._schedule_watch.view()
            for addr, entry in heads.items():
                owner = owners.get(addr)
                entry["name"] = self._addr_to_friendly.get(addr)
                entry["room_id"] = owner.room_id if owner is not None else None
            read_name = self._addr_to_friendly.get(to_read[0]) if to_read is not None else None

        for addr in faulty:
            entry = heads[addr]
            _LOGGER.warning(
                "head %s: weekly schedule %s (empty: %s; different: %s)",
                entry["name"],
                entry["status"],
                ", ".join(entry["empty_days"]) or "none",
                ", ".join(entry["different_days"]) or "none",
            )
        if to_read is not None and read_name is not None:
            self._tx.publish(
                f"{self._source}/{read_name}/get",
                json.dumps({f"schedule_{to_read[1]}": ""}),
                retain=False,
            )
        # Never overwrite the previous run's view before it had time to come back.
        if self._schedule_watch_restored or mono >= self._schedule_watch_publish_from:
            self._schedule_watch_restored = True
            text = json.dumps({"heads": heads})
            with self._pub_lock:
                self._publish_retained_if_changed(
                    f"{self._base}/bridge/schedule_watch", text, text, force=False, record=True
                )

    def _stored_week(self, room: CoordinatorRoom) -> dict[str, DaySteps] | None:
        """The week every head of ``room`` should hold, built as it is for a write."""
        try:
            comfort, setback = self._resolve_comfort_setback(room, (), None, None)
            _, payloads = build_z2m_schedule_payloads(
                (room.schedule or {}).get("days") or {}, comfort, setback
            )
        except (SetpointValidationError, ScheduleWriteValidationError):
            return None
        week: dict[str, DaySteps] = {}
        for payload in payloads:
            day = payload["weekly_schedule"]
            steps = day_steps(day["transitions"])
            if steps is not None:
                week[day["dayofweek"][0]] = steps
        return week

    # --- boiler relay shadow mode (read only) ---------------------------------------------------

    def _on_shadow_message(self, topic: str, raw: str | bytes) -> None:
        """Feed the relay shadow with a message of its bridge prefix. Reads only: never writes."""
        prefix = f"{self._shadow_source}/"
        if self._shadow is None or not topic.startswith(prefix):
            return
        self._shadow.ingest(topic[len(prefix) :], raw, self._now())

    def _tick_relay_shadow(self, mono: float, wall: datetime) -> None:
        """Advance the shadow and publish ``bridge/relay_shadow`` on a decision change or at the
        publish interval. The coordinator's own topic is the shadow's ONLY output."""
        if self._shadow is None:
            return
        payload = self._shadow.evaluate(mono, wall.timestamp())
        decisions = RelayShadow.decisions(payload)
        due = (
            self._shadow_last_publish is None
            or mono - self._shadow_last_publish >= self._shadow_publish_interval_s
            or decisions != self._shadow_last_decisions
        )
        if not due:
            return
        self._shadow_last_publish = mono
        self._shadow_last_decisions = decisions
        self._tx.publish(f"{self._base}/bridge/relay_shadow", json.dumps(payload), retain=True)

    # --- boiler relays on Zigbee2MQTT: shadow + drive (closed by default) ---------------------

    def _tick_relays_z2m(self, mono: float, wall: datetime) -> None:
        """Evaluate the Zigbee2MQTT relays, step their drivers, send what an ARMED driver asks,
        and publish ``<base>/bridge/relays`` on change or at the shadow publish interval."""
        if self._z2m_relays is None:
            return
        with self._lock:
            # Only rooms on this prefix: a room elsewhere is unknown to the relay, never idle.
            rooms = [
                StoreRoom(r.room_id, r.name, tuple(r.members))
                for r in self._store.rooms()
                if r.prefix.rstrip("/") == self._source
            ]
        payload = self._z2m_relays.evaluate_rooms(rooms, mono, wall.timestamp())
        connected = self._transport_connected()
        source_online = self._z2m_relays.source_online
        any_armed = False
        for relay_id, entry in payload["relays"].items():
            driver = self._drivers[relay_id]
            relay = self._z2m_relays.relay_input(relay_id)
            wanted = entry["wanted"]
            commands = driver.step(
                mono,
                wanted=wanted.get(DRIVE_RULE_NAME),
                baseline=wanted.get("baseline"),
                reported=relay.reported,
                present=relay.present,
                available=relay.available,
                source_online=source_online,
                connected=connected,
                relay_seen_at=relay.seen_at,
                wall_ts=wall.timestamp(),
            )
            if driver.armed:
                any_armed = True
                for state in commands:
                    self._publish_relay_command(relay, state)
            entry["drive"] = driver.status()
        payload["mode"] = "drive" if any_armed else "shadow"
        payload["writes"] = "relay" if any_armed else "none"
        payload["drive_enabled"] = self._relay_drive

        key = json.dumps(
            {
                rid: (
                    r.get("reported"),
                    r.get("wanted"),
                    r.get("unknown_reason"),
                    {k: v for k, v in r["drive"].items() if k not in ("pending", "unknown_for_s")},
                )
                for rid, r in payload["relays"].items()
            },
            sort_keys=True,
        )
        due = (
            self._relays_last_publish is None
            or mono - self._relays_last_publish >= self._shadow_publish_interval_s
            or key != self._relays_last_key
        )
        if not due:
            return
        self._relays_last_publish = mono
        self._relays_last_key = key
        self._tx.publish(f"{self._base}/bridge/relays", json.dumps(payload), retain=True)

    def _publish_relay_command(self, relay: Any, state: bool) -> None:
        """The ONLY code that commands a boiler relay: ``<source>/<relay>/set`` then a read of the
        state (``/get``) so that the confirmation is the relay's own report. Reached only from an
        armed driver (``relay_drive`` on and the relay's ``drive`` flag set)."""
        if relay.friendly is None:
            return
        key = relay.state_key
        value: Any = state if key == "relay_on" else ("ON" if state else "OFF")
        topic = f"{self._source}/{relay.friendly}"
        _LOGGER.warning("boiler relay %s: command %s", relay.friendly, "ON" if state else "OFF")
        self._tx.publish(f"{topic}/set", json.dumps({key: value}), retain=False)
        self._tx.publish(f"{topic}/get", json.dumps({key: ""}), retain=False)

    # --- source (Zigbee2MQTT) ingestion ---------------------------------------------------------

    def _on_source_message(self, topic: str, raw: str | bytes) -> None:
        prefix = f"{self._source}/"
        if not topic.startswith(prefix):
            return
        suffix = topic[len(prefix) :]
        if self._shadow is not None and self._shadow_source == self._source:
            self._shadow.ingest(suffix, raw, self._now())
        if self._z2m_relays is not None:
            self._z2m_relays.ingest(suffix, raw, self._now())
        if suffix == "bridge/devices":
            self._ingest_devices(raw)
            return
        if suffix == "bridge/event" and self._schedule_watch is not None:
            self._ingest_bridge_event(raw)
            return
        if suffix.startswith("bridge/"):
            return
        if suffix.endswith("/availability"):
            friendly = suffix[: -len("/availability")]
            if "/" not in friendly:
                self._ingest_availability(friendly, raw)
            return
        if "/" in suffix:
            return
        self._ingest_state(suffix, raw)

    def _ingest_devices(self, raw: str | bytes) -> None:
        try:
            entries = json.loads(_as_text(raw))
        except (ValueError, UnicodeDecodeError):
            return
        if not isinstance(entries, list):
            return

        with self._lock:
            seen: set[str] = set()
            for entry in entries:
                if not isinstance(entry, dict):
                    continue
                dev = decode_z2m_descriptor(entry)
                # A read-only head (white label) stays out of the fleet: no room can write to it.
                if dev is None or dev.read_only or not (dev.is_head or dev.is_sensor):
                    continue
                friendly = str(entry.get("friendly_name") or dev.name)
                addr = normalize_address(dev.id)
                seen.add(addr)
                existing = self._fleet.get(addr)
                if existing is not None:
                    existing.name = dev.name
                    existing.product_id = dev.product_id or existing.product_id
                    existing.node_id = dev.node_id or existing.node_id
                else:
                    self._fleet[addr] = dev
                self._friendly_to_addr[friendly] = addr
                self._addr_to_friendly[addr] = friendly
                if self._schedule_day_writes and exposes_day_writes(entry):
                    self._day_write_heads.add(addr)
                else:
                    self._day_write_heads.discard(addr)

            if self._schedule_watch is not None and seen:
                self._schedule_watch.keep_only(seen)
            for addr in [a for a in self._fleet if a not in seen]:
                self._fleet.pop(addr, None)
                self._reported_schedules.pop(addr, None)
                self._day_write_heads.discard(addr)
                if self._schedule_watch is not None:
                    self._schedule_watch.forget(addr)
                stale_friendly = self._addr_to_friendly.pop(addr, None)
                if stale_friendly is not None:
                    self._friendly_to_addr.pop(stale_friendly, None)

        if self._enable_holidays:
            self._reconcile_holidays(self._wall_now())
        if self._store.transitions():
            self._run_holds(self._now(), self._wall_now())
        self.republish()

    def _ingest_state(self, friendly: str, raw: str | bytes) -> None:
        try:
            payload = json.loads(_as_text(raw))
        except (ValueError, UnicodeDecodeError):
            return
        if not isinstance(payload, dict):
            return

        now = self._now()
        reactive_writes: list[tuple[DanfossDevice, dict[str, Any]]] = []

        with self._lock:
            addr = self._friendly_to_addr.get(friendly)
            dev = self._fleet.get(addr) if addr else None
            if dev is None:
                return
            decode_z2m_state(dev, payload, now=now)
            key = normalize_address(dev.id)

            # Capture optional Z2M ``schedule_<day>`` read-back properties if exposed (§5.3).
            for short_day, long_day in Z2M_SCHEDULE_DAY_NAMES.items():
                prop = f"schedule_{long_day}"
                if self._schedule_day_writes:
                    # Zigbee2MQTT shows a written ``schedule_<day>`` before the head has it: only
                    # ``weekly_schedule``, which comes from an answer, counts as reported.
                    week = payload.get("weekly_schedule")
                    if isinstance(week, dict) and long_day in (week.get("days") or ()):
                        steps = day_steps(week.get("transitions"))
                        if steps is not None:
                            reported = self._reported_schedules.setdefault(key, {})
                            reported[short_day] = day_text(steps)
                elif prop in payload and payload[prop] is not None:
                    self._reported_schedules.setdefault(key, {})[short_day] = payload[prop]

            if self._schedule_watch is not None and dev.is_head:
                self._schedule_watch.observe(
                    key, payload, now=now, since=self._wall_now().isoformat(timespec="seconds")
                )

            if dev.is_sensor:
                self._telemetry.note_sensor_seen(key, now)
            elif payload.get("load_estimate") is not None:
                self._telemetry.note_load_seen(key, now)
            if "window_open_internal" in payload or "window_open" in payload:
                self._windows.note_report(key, now)

            self._state_seq[key] = self._state_seq.get(key, 0) + 1
            self._state_cv.notify_all()
            self._note_held_locked(key, dev)

            # Event-driven Stage 3 sensor feed & Stage 7B open-window propagation.
            reactive_writes = self._evaluate_event_driven_locked(key, dev, now)

        self._publish_writes(reactive_writes)
        self._republish_soon()

    def _evaluate_event_driven_locked(
        self, dev_addr: str, dev: DanfossDevice, now: float
    ) -> list[tuple[DanfossDevice, dict[str, Any]]]:
        """Run event-driven Stage 3 (sensor/covered change) and Stage 7B (window) for ``dev``."""
        writes: list[tuple[DanfossDevice, dict[str, Any]]] = []
        for room in self._store.rooms():
            if room.room_id not in self._armed_rooms:
                continue
            member_norms = {normalize_address(m) for m in room.members}
            sensor_norm = normalize_address(room.sensor) if room.sensor else None
            is_sensor_for_room = sensor_norm == dev_addr
            is_member = dev_addr in member_norms
            if not (is_sensor_for_room or is_member):
                continue

            members = self._members_of(room.members)
            sensor = self._fleet.get(sensor_norm) if sensor_norm else None

            if self._feed_external_sensor and (is_sensor_for_room or is_member):
                writes.extend(
                    self._telemetry.evaluate_room(
                        room,
                        members,
                        sensor,
                        feed_external_sensor=True,
                        feed_load_mean=self._feed_load_mean,
                        now=now,
                    )
                )
            if self._propagate_window_open and is_member:
                writes.extend(
                    self._window_writes_locked(room, members, now=now, wall=self._wall_now())
                )
        return writes

    def _ingest_availability(self, friendly: str, raw: str | bytes) -> None:
        online = _parse_online(_as_text(raw))
        if online is None:
            return
        now = self._now()
        reactive_writes: list[tuple[DanfossDevice, dict[str, Any]]] = []
        with self._lock:
            was_offline = self._availability.get(friendly) is False
            self._availability[friendly] = online
            addr = self._friendly_to_addr.get(friendly)
            dev = self._fleet.get(addr) if addr else None
            if dev is None:
                return
            if online and dev.online is False:
                self._signal_schedule_watch(normalize_address(dev.id), REASON_ONLINE)
            if online and (was_offline or not dev.online):
                self._holds.head_back(normalize_address(dev.id), now)
            dev.online = online
            if dev.is_sensor and online:
                self._telemetry.note_sensor_seen(addr or normalize_address(dev.id), now)
            reactive_writes = self._evaluate_event_driven_locked(
                normalize_address(dev.id), dev, now
            )
        self._publish_writes(reactive_writes)
        self._republish_soon()

    # --- publication ----------------------------------------------------------------------------

    def _members_of(self, addresses: tuple[str, ...]) -> list[DanfossDevice]:
        out: list[DanfossDevice] = []
        for addr in addresses:
            dev = self._fleet.get(normalize_address(addr))
            if dev is not None:
                out.append(dev)
        return out

    def _for_hold(self, dev: DanfossDevice) -> DanfossDevice:
        """``dev`` with the last availability received, even before ``bridge/devices``."""
        friendly = self._addr_to_friendly.get(normalize_address(dev.id), dev.name)
        return replace(dev, online=self._availability.get(friendly, dev.online))

    def _transport_connected(self) -> bool | None:
        connected = getattr(self._tx, "connected", None)
        return connected if isinstance(connected, bool) else None

    def _republish_soon(self) -> None:
        """Publish the views at the next tick (at once when no tick runs)."""
        if self._tick_interval_s <= 0:
            self.republish()

    def _transport_generation(self) -> int | None:
        generation = getattr(self._tx, "connect_generation", None)
        return generation if isinstance(generation, int) else None

    def _check_reconnect(self) -> bool:
        """Detect a broker reconnection since the last tick; resend everything if so.

        A transport exposing ``connect_generation`` (count of successful connections) catches an
        outage shorter than a tick; otherwise a ``connected`` False -> True edge between two ticks.

        The transport connects in the background: the broker may accept the FIRST connection only
        after ``start()``. The full state is then sent again too (what was published before may be
        lost), but nothing was missed, so no input is forgotten.
        """
        connected = self._transport_connected()
        generation = self._transport_generation()
        first = self._connect_generation == 0 and generation == 1
        if generation is not None:
            reconnected = generation != self._connect_generation and connected is not False
            if reconnected:
                self._connect_generation = generation
        else:
            reconnected = connected is True and self._was_connected is False
        if connected is not None:
            self._was_connected = connected
        if reconnected and first:
            _LOGGER.info("room coordinator: broker connected, publishing the full state")
            self._tx.publish(f"{self._base}/bridge/state", AVAIL_ONLINE, retain=True)
            self._relays_last_publish = None
            self.republish(force=True)
        elif reconnected:
            self.on_broker_reconnect()
        return reconnected

    def on_broker_reconnect(self) -> None:
        """Resend the full state once after a broker reconnection.

        The broker may have replaced ``bridge/state`` by the ``offline`` last will, and a
        publication made while disconnected may be lost: forget what was sent and send it all.
        """
        _LOGGER.info("room coordinator: broker reconnected, republishing the full state")
        self._tx.publish(f"{self._base}/bridge/state", AVAIL_ONLINE, retain=True)
        if self._z2m_relays is not None:
            # Messages may have been lost meanwhile: inputs are unknown until reported again, and
            # an armed relay gets its commanded state again (design §5.3).
            self._z2m_relays.invalidate_inputs(before=self._last_tick_mono)
            for driver in self._drivers.values():
                driver.request_resend()
            self._relays_last_publish = None
        with self._pub_lock:
            self._published.pop(f"{self._base}/bridge/schedule_watch", None)
        self.republish(force=True)

    def _publish_retained_if_changed(
        self, topic: str, payload: str, key: str, *, force: bool, record: bool
    ) -> bool:
        """Publish ``payload`` unless ``key`` equals the last one sent. Caller holds _pub_lock."""
        if not force and self._published.get(topic) == key:
            return False
        self._tx.publish(topic, payload, retain=True)
        if record:
            self._published[topic] = key
        else:
            self._published.pop(topic, None)
        return True

    def republish(self, *, force: bool = False) -> None:
        """Recompute ``bridge/rooms``, ``bridge/holidays``, ``bridge/heat_demand``; publish changes.

        A topic is published only when its serialized content differs from the last one sent, or
        with ``force`` (start, ``refresh`` request, broker reconnection). ``bridge/heat_demand``
        carries a timestamp and a validity window: it is compared without ``ts`` and resent at
        least every third of its validity so a consumer never sees it expire.
        """
        with self._lock:
            wall_now = self._wall_now()
            rooms = self._store.rooms()
            views: list[dict[str, Any]] = []
            heat_members: dict[str, list[DanfossDevice]] = {}
            names: dict[str, str] = {}
            for room in rooms:
                members = self._members_of(room.members)
                sensor = self._fleet.get(normalize_address(room.sensor)) if room.sensor else None
                open_hold = self._store.open_hold(room.room_id)
                view = build_room_view(
                    room,
                    members,
                    sensor,
                    reconcile_blocked=self._reconcile.blocked_members(room),
                    now=wall_now,
                    drift_room=without_held_keys(room) if open_hold else None,
                )
                if open_hold:
                    view["hold_id"] = open_hold.hold_id
                transition = self._store.transition(room.room_id)
                if transition is not None:
                    view["transition"] = self._transition_view_locked(
                        transition, self._now(), wall_now
                    )
                armed_source = self._armed_source(room.room_id)
                view["armed"] = armed_source is not None
                view["armed_source"] = armed_source
                view["settings_pending"] = room.settings_pending
                views.append(view)
                heat_members[room.room_id] = members
                names[room.room_id] = room.name
            holidays_payload = build_holidays_view(self._store.holidays(), now=wall_now)

            heat = build_heat_demand(heat_members, names, valid_for_s=self._valid)
            armed_rooms = self._armed_rooms
            holds_json = json.dumps(
                {
                    h.hold_id: build_hold_view(
                        h,
                        {a: self._for_hold(d) for a, d in self._fleet.items()},
                        blocked=self._hold_blocked_locked(h, armed_rooms),
                        overdue=self._holds.is_overdue(h, now=self._now(), wall=wall_now),
                    )
                    for h in self._store.holds()
                }
            )

        rooms_json = json.dumps(views)
        holidays_json = json.dumps(holidays_payload)
        heat_key = json.dumps({k: v for k, v in heat.items() if k != "ts"}, sort_keys=True)
        # A publication made while the transport reports a disconnection is not remembered, so the
        # next tick sends it again.
        record = self._transport_connected() is not False
        mono = self._now()
        with self._pub_lock:
            self._publish_retained_if_changed(
                f"{self._base}/bridge/rooms", rooms_json, rooms_json, force=force, record=record
            )
            self._publish_retained_if_changed(
                f"{self._base}/bridge/holidays",
                holidays_json,
                holidays_json,
                force=force,
                record=record,
            )
            holds_topic = f"{self._base}/bridge/holds"
            # Nothing on this topic for an installation that does not use holds.
            if self._enable_holds or holds_json != "{}" or holds_topic in self._published:
                self._publish_retained_if_changed(
                    holds_topic, holds_json, holds_json, force=force, record=record
                )
            heartbeat = max(1.0, self._valid / 3)
            stale = self._heat_demand_last is None or mono - self._heat_demand_last >= heartbeat
            if self._publish_retained_if_changed(
                f"{self._base}/bridge/heat_demand",
                json.dumps(heat),
                heat_key,
                force=force or stale,
                record=record,
            ):
                self._heat_demand_last = mono if record else None

    def _publish_writes(self, writes: Sequence[tuple[DanfossDevice, dict[str, Any]]]) -> None:
        for dev, payload in writes:
            self._publish_payload(dev, payload)

    def _owner_armed(self, addr: str) -> tuple[str | None, bool]:
        """The room owning head ``addr`` (normalized) and whether it is armed now."""
        with self._lock:
            owner = next(
                (
                    r.room_id
                    for r in self._store.rooms()
                    if addr in {normalize_address(m) for m in r.members}
                ),
                None,
            )
            return owner, owner is not None and owner in self._armed_rooms

    def _publish_payload(self, dev: DanfossDevice, payload: Mapping[str, Any]) -> None:
        addr = normalize_address(dev.id)
        owner, armed = self._owner_armed(addr)
        with self._lock:
            friendly = self._addr_to_friendly.get(addr, dev.name)
        if not armed:
            # Last guard: a room disarmed while a job or a tick was running gets no further /set.
            _LOGGER.info(
                "room coordinator: /set to %s dropped, its room %s is not armed", friendly, owner
            )
            return
        out = dict(payload)
        if self._schedule_day_writes and addr in self._day_write_heads:
            out = day_write_payload(out)
        self._tx.publish(f"{self._source}/{friendly}/set", json.dumps(out), retain=False)
        if payload.get("window_open_external") is True and dev.radiator_covered is True:
            _LOGGER.warning(
                "room coordinator: open window sent to %s (room %s), which is in covered-radiator "
                "mode and may ignore it and keep heating",
                friendly,
                owner,
            )
        if self._schedule_watch is not None and "weekly_schedule" in payload:
            with self._lock:
                self._schedule_watch.schedule_written(
                    addr, now=self._now(), since=self._wall_now().isoformat(timespec="seconds")
                )

    # --- request dispatch -----------------------------------------------------------------------

    def _on_request(self, topic: str, raw: str | bytes) -> None:
        prefix = f"{self._base}/bridge/request/"
        if not topic.startswith(prefix):
            return
        action = topic[len(prefix) :]
        if self._transaction_begin(action, raw) is _DUPLICATE:
            return
        if action == _SETPOINT_ACTION:
            self._on_set_setpoint(raw)
            return
        if action in _SCHEDULE_SET_ACTIONS:
            self._on_set_schedule(action, raw)
            return
        if action in _SCHEDULE_GET_ACTIONS:
            self._on_get_schedule(action, raw)
            return
        if action in _SCHEDULE_RESTORE_ACTIONS:
            self._on_set_mode(action, raw, forced_mode="schedule")
            return
        if action in _COMFORT_SETBACK_ACTIONS:
            self._on_set_comfort_setback(action, raw)
            return
        if action == _MODE_ACTION:
            self._on_set_mode(action, raw)
            return
        if action == _SETTINGS_ACTION:
            self._on_set_settings(raw)
            return
        reply = self._handle_request(action, raw)
        self._send_response(action, reply)

    def _respond(self, action: str, reply: dict[str, Any], transaction: Any) -> None:
        if transaction is not None:
            reply["transaction"] = transaction
        self._send_response(action, reply)

    def _send_response(self, action: str, reply: dict[str, Any]) -> None:
        """Publish a request response at once and remember it for its ``transaction``."""
        text = json.dumps(reply)
        self._tx.publish(f"{self._base}/bridge/response/{action}", text, retain=False)
        transaction = reply.get("transaction")
        if transaction is None:
            return
        key = (action, json.dumps(transaction, sort_keys=True))
        with self._txn_lock:
            entry = self._txn.get(key)
            if entry is not None:
                self._txn[key] = (entry[0], entry[1], text)

    def _transaction_begin(self, action: str, raw: str | bytes) -> object | None:
        """Register a request's ``transaction``; return ``_DUPLICATE`` for a repeated one.

        A repeated request (same action, same ``transaction``, same payload) inside the bounded
        window gets the response already sent, or nothing while the first one is still running;
        it is never applied twice. A request without ``transaction`` is not tracked.
        """
        try:
            payload = json.loads(_as_text(raw)) if raw else {}
        except (ValueError, UnicodeDecodeError):
            return None
        if not isinstance(payload, dict) or payload.get("transaction") is None:
            return None
        if action in _HOLD_ACTIONS:
            return None  # ``hold_id`` already does it, and the answer must be the current state
        key = (action, json.dumps(payload["transaction"], sort_keys=True))
        digest = json.dumps(payload, sort_keys=True, default=str)
        now = self._now()
        with self._txn_lock:
            while self._txn:
                oldest_key, (seen, _d, _r) = next(iter(self._txn.items()))
                if now - seen < TRANSACTION_CACHE_TTL_S and len(self._txn) < TRANSACTION_CACHE_MAX:
                    break
                self._txn.pop(oldest_key)
            entry = self._txn.get(key)
            if entry is None or entry[1] != digest:
                self._txn[key] = (now, digest, None)
                self._txn.move_to_end(key)
                return key
            cached = entry[2]
        _LOGGER.info(
            "room coordinator: duplicate request %s (transaction %s) not applied again",
            action,
            key[1],
        )
        if cached is not None:
            self._tx.publish(f"{self._base}/bridge/response/{action}", cached, retain=False)
        return _DUPLICATE

    def _parse_armed_room_request(
        self, action: str, raw: str | bytes, gate_label: str
    ) -> tuple[dict[str, Any], Any, CoordinatorRoom] | None:
        try:
            payload = json.loads(_as_text(raw)) if raw else {}
            if not isinstance(payload, dict):
                raise RoomStoreError("request payload must be a JSON object")
        except (ValueError, UnicodeDecodeError) as err:
            self._respond(action, {"status": "error", "error": f"invalid JSON: {err}"}, None)
            return None

        transaction = payload.get("transaction")
        try:
            with self._lock:
                room = self._store.get(_extract_room_id(payload))
        except RoomStoreError as err:
            self._respond(action, {"status": "error", "error": str(err)}, transaction)
            return None

        if room.room_id not in self._armed_rooms:
            self._respond(
                action,
                {
                    "status": "closed",
                    "error": (
                        f"room {room.room_id!r} is not armed for {gate_label} "
                        "(closed by default; add it to armed_rooms for a supervised trial)"
                    ),
                },
                transaction,
            )
            return None

        return payload, transaction, room

    def _split_members(self, room: CoordinatorRoom) -> tuple[list[DanfossDevice], list[str]]:
        with self._lock:
            present = self._members_of(room.members)
            present_addrs = {normalize_address(d.id) for d in present}
            absent = [a for a in room.members if normalize_address(a) not in present_addrs]
            return present, absent

    def _capture_baselines(self, present: Sequence[DanfossDevice]) -> None:
        with self._state_cv:
            for dev in present:
                addr = normalize_address(dev.id)
                self._write_baseline[addr] = self._state_seq.get(addr, 0)

    def _spawn_job(self, kind: str, room_id: str, target: Callable[..., None], *args: Any) -> None:
        name = f"{kind}-{room_id}"
        thread = threading.Thread(target=target, args=args, name=name, daemon=True)
        with self._lock:
            for done in [t for t in self._room_jobs if t.ident is not None and not t.is_alive()]:
                self._room_jobs.pop(done)
            self._room_jobs[thread] = room_id
        self._jobs.append(thread)
        thread.start()

    # --- Stage 2: setpoint fan-out (closed by default) -----------------------------------------

    def _on_set_setpoint(self, raw: str | bytes) -> None:
        parsed = self._parse_armed_room_request(_SETPOINT_ACTION, raw, "setpoint fan-out")
        if parsed is None:
            return
        payload, transaction, room = parsed
        source = str(payload.get("source") or "user")
        present, absent = self._split_members(room)

        try:
            value = validate_setpoint(payload.get("setpoint"), present)
        except SetpointValidationError as err:
            self._respond(
                _SETPOINT_ACTION,
                {"status": "error", "error": str(err), "job_status": "failed"},
                transaction,
            )
            return

        self._capture_baselines(present)
        # After the writes of a hold pass already decided, never between them.
        with self._hold_pass, self._lock:
            hold = self._store.open_hold(room.room_id)
            returning = hold is not None and hold.state == "returning"
            if hold is None:
                with contextlib.suppress(RoomStoreError):
                    self._store.update_desired(room.room_id, {"setpoint": value})
            elif not returning:
                # Reaches the heads, does not outlive the hold, and is not undone by a late pose.
                heads = {a: "replaced" if p == "pose" else p for a, p in hold.heads.items()}
                self._save_holds_locked([replace(hold, heads=heads)])
            if not returning:
                self._reconcile.reset_room(room.room_id)
        if returning:
            # Decided under the lock: answered even if the hold closes right now.
            self._respond(
                _SETPOINT_ACTION,
                {
                    "status": "error",
                    "error": f"room {room.room_id!r} has an open hold: its heads are being "
                    "returned, try again once it is closed (nothing was changed)",
                    "job_status": "failed",
                },
                transaction,
            )
            return
        self.republish()

        self._spawn_job(
            "setpoint",
            room.room_id,
            self._run_setpoint_job,
            room.room_id,
            value,
            present,
            absent,
            source,
            transaction,
            None if hold is None else hold.hold_id,
        )

    def _run_setpoint_job(
        self,
        room_id: str,
        value: float,
        present: list[DanfossDevice],
        absent: list[str],
        source: str,
        transaction: Any,
        hold_id: str | None,
    ) -> None:
        def _over() -> bool:
            """The hold this request came over has ended: its return must not be undone."""
            if hold_id is None:
                return False
            with self._lock:
                hold = self._store.find_hold(hold_id)
                return hold is None or hold.state != "active"

        def _publish(dev: DanfossDevice, prop: str, written: float) -> None:
            # Under the lock of the hold pass: a return always leaves after this write.
            with self._hold_pass:
                if not _over():
                    self._publish_set(dev, prop, written)

        def _confirm(dev: DanfossDevice, target: float) -> tuple[str, str | None]:
            if _over():
                return HEAD_UNREACHABLE, "the hold ended during the job: write dropped"
            return self._confirm_setpoint(dev, target)

        job = run_setpoint_job(
            room_id=room_id,
            value=value,
            members=present,
            source=source,
            publish_fn=_publish,
            confirm_fn=_confirm,
            retries=self._setpoint_retries,
        )
        for addr in absent:
            job.heads.append(
                HeadWriteResult(
                    address=addr,
                    friendly=addr,
                    status=HEAD_UNREACHABLE,
                    detail="member not reported by the bridge",
                )
            )
        if absent:
            recompute_status(job)
        job_dict = job.to_dict()
        reply = {
            "status": "ok",
            "job_status": job_dict["status"],
            "room_id": job_dict["room_id"],
            "setpoint": job_dict["setpoint"],
            "property": job_dict["property"],
            "heads": job_dict["heads"],
        }
        self._respond(_SETPOINT_ACTION, reply, transaction)
        self.republish()

    def _publish_set(self, dev: DanfossDevice, prop: str, value: float) -> None:
        self._publish_payload(dev, {prop: float(value)})

    def _wait_confirm(
        self,
        dev: DanfossDevice,
        predicate: Callable[[DanfossDevice], bool],
        mismatch_detail: Callable[[DanfossDevice], str],
        *,
        require_fresh: bool = False,
    ) -> tuple[str, str | None]:
        addr = normalize_address(dev.id)
        baseline = self._write_baseline.get(addr, 0)
        deadline = time.monotonic() + self._setpoint_timeout_s
        with self._state_cv:
            while True:
                cur = self._fleet.get(addr)
                if (
                    cur is not None
                    and (not require_fresh or self._state_seq.get(addr, 0) > baseline)
                    and predicate(cur)
                ):
                    return HEAD_APPLIED, None
                if self._stopping.is_set():
                    return HEAD_UNREACHABLE, "coordinator stopping"
                if not self._owner_armed(addr)[1]:
                    return HEAD_UNREACHABLE, "room disarmed during the job: write dropped"
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    if self._state_seq.get(addr, 0) > baseline and cur is not None:
                        return HEAD_MISMATCH, mismatch_detail(cur)
                    return HEAD_UNREACHABLE, "no state reported within timeout"
                self._state_cv.wait(remaining)

    def _confirm_setpoint(self, dev: DanfossDevice, target: float) -> tuple[str, str | None]:
        return self._wait_confirm(
            dev,
            lambda cur: (
                cur.setpoint is not None and abs(cur.setpoint - target) <= _SETPOINT_MATCH_C
            ),
            lambda cur: f"reported {cur.setpoint} °C, wanted {target} °C",
        )

    # --- Stage 4: weekly schedule, comfort/setback & modes ------------------------------------

    def _on_get_schedule(self, action: str, raw: str | bytes) -> None:
        try:
            payload = json.loads(_as_text(raw)) if raw else {}
            if not isinstance(payload, dict):
                raise RoomStoreError("request payload must be a JSON object")
        except (ValueError, UnicodeDecodeError) as err:
            self._respond(action, {"status": "error", "error": f"invalid JSON: {err}"}, None)
            return

        transaction = payload.get("transaction")
        try:
            with self._lock:
                room = self._store.get(_extract_room_id(payload))
                reported: dict[str, dict[str, Any]] = {}
                for addr in room.members:
                    norm = normalize_address(addr)
                    if norm in self._reported_schedules:
                        reported[addr] = dict(self._reported_schedules[norm])
        except RoomStoreError as err:
            self._respond(
                action, {"status": "error", "code": "unknown_room", "error": str(err)}, transaction
            )
            return

        sched = room.schedule or {}
        raw_days = sched.get("days")
        days: Mapping[str, Any] = raw_days if isinstance(raw_days, Mapping) else {}
        comfort = sched.get("comfort", room.desired.get("comfort"))
        setback = sched.get("setback", room.desired.get("setback"))
        schedule_obj = Schedule(
            target={"type": "room", "id": room.room_id},
            name=room.name,
            comfort=float(comfort) if isinstance(comfort, (int, float)) else None,
            setback=float(setback) if isinstance(setback, (int, float)) else None,
            days={d: list(days.get(d, [])) for d in DAYS},
            source="coordinator",
            read_at=self._wall_now().isoformat(timespec="seconds"),
        ).to_dict()
        self._respond(
            action,
            {
                "status": "ok",
                "room_id": room.room_id,
                "schedule": room.schedule,
                "reported_schedules": reported,
                "data": schedule_obj,
            },
            transaction,
        )

    def _resolve_comfort_setback(
        self,
        room: CoordinatorRoom,
        present: Sequence[DanfossDevice],
        raw_comfort: Any,
        raw_setback: Any,
    ) -> tuple[float, float]:
        sched = room.schedule or {}
        c_val = (
            raw_comfort
            if raw_comfort is not None
            else sched.get("comfort", room.desired.get("comfort", _DEFAULT_COMFORT_C))
        )
        s_val = (
            raw_setback
            if raw_setback is not None
            else sched.get("setback", room.desired.get("setback", _DEFAULT_SETBACK_C))
        )
        if present:
            return validate_setpoint(c_val, present), validate_setpoint(s_val, present)
        return (
            validate_step_setpoint(c_val, label="comfort"),
            validate_step_setpoint(s_val, label="setback"),
        )

    def _on_set_schedule(self, action: str, raw: str | bytes) -> None:
        parsed = self._parse_armed_room_request(action, raw, "schedule fan-out")
        if parsed is None:
            return
        payload, transaction, room = parsed
        if self._refuse_while_held(action, room, transaction):
            return
        present, absent = self._split_members(room)

        raw_days = payload.get("days")
        if raw_days is None and isinstance(room.schedule, Mapping):
            raw_days = room.schedule.get("days")

        try:
            comfort, setback = self._resolve_comfort_setback(
                room, present, payload.get("comfort"), payload.get("setback")
            )
            if raw_days is None:
                raise ScheduleWriteValidationError("days is required")
            canonical_days, day_payloads = build_z2m_schedule_payloads(raw_days, comfort, setback)
        except (SetpointValidationError, ScheduleWriteValidationError) as err:
            errors = err.errors if isinstance(err, ScheduleWriteValidationError) else []
            first = errors[0] if errors else {}
            self._respond(
                action,
                {
                    "status": "error",
                    "code": first.get("code", "invalid_schedule"),
                    "error": str(err),
                    "errors": errors,
                    "day": first.get("day"),
                    "job_status": "failed",
                },
                transaction,
            )
            return

        preheat = (
            bool(payload["preheat"])
            if isinstance(payload.get("preheat"), bool)
            else bool(room.desired.get("preheat", False))
        )
        mode = str(payload.get("mode") or "schedule").strip().lower()
        if mode not in _VALID_MODES:
            self._respond(
                action,
                {"status": "error", "error": f"unsupported mode {mode!r}", "job_status": "failed"},
                transaction,
            )
            return

        stored_sched = {"comfort": comfort, "setback": setback, "days": canonical_days}
        self._capture_baselines(present)
        with self._lock:
            remove_keys = ("setpoint",) if mode == "schedule" else ()
            try:
                with self._edge_batch_locked(undo=True):
                    self._store.set_schedule(room.room_id, stored_sched)
                    self._change_mode_locked(
                        room.room_id,
                        {"comfort": comfort, "setback": setback, "mode": mode, "preheat": preheat},
                        remove_keys,
                    )
            except OSError as err:
                self._refuse_not_stored(action, err, transaction)
                return
            self._reconcile.reset_room(room.room_id)
            self._schedule_jobs[room.room_id] += 1
        self.republish()

        if mode == "schedule":
            prog_mode = "schedule_with_preheat" if preheat else "schedule"
        else:
            prog_mode = "setpoint"
        self._spawn_job(
            "schedule",
            room.room_id,
            self._run_schedule_job,
            action,
            room.room_id,
            present,
            absent,
            day_payloads,
            prog_mode,
            mode == "schedule",
            transaction,
        )

    def _run_schedule_job(self, action: str, room_id: str, *args: Any) -> None:
        """Run a job counted in ``_schedule_jobs`` by its caller."""
        try:
            self._write_schedule(action, room_id, *args)
        finally:
            with self._lock:
                self._schedule_jobs[room_id] -= 1

    def _write_schedule(
        self,
        action: str,
        room_id: str,
        present: list[DanfossDevice],
        absent: list[str],
        day_payloads: list[dict[str, Any]],
        prog_mode: str,
        want_schedule_active: bool,
        transaction: Any,
    ) -> None:
        def _write_head(dev: DanfossDevice) -> None:
            for p in day_payloads:
                self._publish_payload(dev, p)
            self._note_request_write(dev, room_id)
            self._publish_payload(dev, {"programming_operation_mode": prog_mode})

        def _confirm_head(dev: DanfossDevice) -> tuple[str, str | None]:
            return self._wait_confirm(
                dev,
                lambda cur: cur.schedule_active is want_schedule_active,
                lambda cur: (
                    f"reported schedule_active={cur.schedule_active}, wanted {want_schedule_active}"
                ),
                require_fresh=True,
            )

        heads = run_head_write_loop(
            present, write_fn=_write_head, confirm_fn=_confirm_head, retries=self._setpoint_retries
        )
        for addr in absent:
            heads.append(
                HeadWriteResult(
                    address=addr,
                    friendly=addr,
                    status=HEAD_UNREACHABLE,
                    detail="member not reported by the bridge",
                )
            )
        data: dict[str, Any] = {"target": {"type": "room", "id": room_id}, "written": True}
        if action in _SCHEDULE_RESTORE_ACTIONS:
            data["restored"] = True
        reply = {
            "status": "ok",
            "job_status": _job_status(heads),
            "room_id": room_id,
            "programming_operation_mode": prog_mode,
            "heads": [h.to_dict() for h in heads],
            "data": data,
        }
        self._respond(action, reply, transaction)
        self.republish()

    def _on_set_comfort_setback(self, action: str, raw: str | bytes) -> None:
        parsed = self._parse_armed_room_request(action, raw, "comfort/setback write")
        if parsed is None:
            return
        payload, transaction, room = parsed
        if self._refuse_while_held(action, room, transaction):
            return
        present, absent = self._split_members(room)

        raw_comfort = payload.get("comfort")
        raw_setback = payload.get("setback")
        raw_pause = payload.get("pause", payload.get("pause_setpoint"))
        if raw_comfort is None and raw_setback is None and raw_pause is None:
            self._respond(
                action,
                {
                    "status": "error",
                    "error": "give at least one of comfort, setback, pause",
                    "job_status": "failed",
                },
                transaction,
            )
            return

        try:
            comfort, setback = self._resolve_comfort_setback(
                room, present, raw_comfort, raw_setback
            )
            pause_sp: float | None = None
            if raw_pause is not None:
                pause_sp = (
                    validate_setpoint(raw_pause, present)
                    if present
                    else validate_step_setpoint(raw_pause, label="pause")
                )
            sched_days = room.schedule.get("days") if isinstance(room.schedule, Mapping) else None
            day_payloads: list[dict[str, Any]] = []
            canonical_days: dict[str, list[dict[str, str]]] | None = None
            if (raw_comfort is not None or raw_setback is not None) and isinstance(
                sched_days, Mapping
            ):
                canonical_days, day_payloads = build_z2m_schedule_payloads(
                    sched_days, comfort, setback
                )
        except (SetpointValidationError, ScheduleWriteValidationError) as err:
            self._respond(
                action, {"status": "error", "error": str(err), "job_status": "failed"}, transaction
            )
            return

        desired_updates: dict[str, Any] = {"comfort": comfort, "setback": setback}
        if pause_sp is not None:
            desired_updates["pause_setpoint"] = pause_sp

        current_mode = str(room.desired.get("mode") or "schedule").strip().lower()
        preheat = bool(room.desired.get("preheat", False))

        self._capture_baselines(present)
        with self._lock:
            if canonical_days is not None:
                self._store.set_schedule(
                    room.room_id, {"comfort": comfort, "setback": setback, "days": canonical_days}
                )
            if pause_sp is not None and current_mode == "pause":
                desired_updates["setpoint"] = pause_sp
            self._store.update_desired(room.room_id, desired_updates)
            self._reconcile.reset_room(room.room_id)
            if day_payloads:
                self._schedule_jobs[room.room_id] += 1
        self.republish()

        if day_payloads:
            # R3: changing comfort or setback rewrites the schedule on every member.
            prog_mode = (
                ("schedule_with_preheat" if preheat else "schedule")
                if current_mode == "schedule"
                else "setpoint"
            )
            self._spawn_job(
                "comfort-setback",
                room.room_id,
                self._run_schedule_job,
                action,
                room.room_id,
                present,
                absent,
                day_payloads,
                prog_mode,
                current_mode == "schedule",
                transaction,
            )
        elif pause_sp is not None and current_mode == "pause":
            self._spawn_job(
                "pause-setpoint",
                room.room_id,
                self._run_pause_or_mode_job,
                action,
                room.room_id,
                present,
                absent,
                "pause",
                pause_sp,
                "setpoint",
                transaction,
            )
        else:
            self._respond(
                action,
                {"status": "ok", "room_id": room.room_id, "desired": desired_updates, "heads": []},
                transaction,
            )

    def _on_set_mode(
        self, action: str, raw: str | bytes, *, forced_mode: str | None = None
    ) -> None:
        parsed = self._parse_armed_room_request(action, raw, "mode change")
        if parsed is None:
            return
        payload, transaction, room = parsed
        present, absent = self._split_members(room)

        mode = (forced_mode or str(payload.get("mode") or "")).strip().lower()
        if mode not in _VALID_MODES:
            self._respond(
                action,
                {
                    "status": "error",
                    "error": f"mode must be one of {sorted(_VALID_MODES)}",
                    "job_status": "failed",
                },
                transaction,
            )
            return

        preheat = bool(room.desired.get("preheat", False))
        day_payloads: list[dict[str, Any]] = []
        hold_setpoint: float | None = None

        if mode in ("manual", "pause"):
            raw_sp = payload.get("setpoint")
            if raw_sp is None:
                if mode == "pause":
                    raw_sp = room.desired.get("pause_setpoint", _DEFAULT_PAUSE_C)
                else:
                    raw_sp = room.desired.get("setpoint")
                    if raw_sp is None:
                        reported_sps = [d.setpoint for d in present if d.setpoint is not None]
                        raw_sp = reported_sps[0] if reported_sps else _DEFAULT_COMFORT_C
            try:
                hold_setpoint = (
                    validate_setpoint(raw_sp, present)
                    if present
                    else validate_step_setpoint(raw_sp, label="setpoint")
                )
            except SetpointValidationError as err:
                self._respond(
                    action,
                    {"status": "error", "error": str(err), "job_status": "failed"},
                    transaction,
                )
                return
            desired_updates: dict[str, Any] = {"mode": mode, "setpoint": hold_setpoint}
            if mode == "pause":
                desired_updates["pause_setpoint"] = hold_setpoint
            remove_keys: tuple[str, ...] = ()
            prog_mode = "setpoint"
        else:
            # Returning to schedule: rewrite stored schedule unless mode_change_keeps_schedule.
            if not self._mode_change_keeps_schedule and isinstance(room.schedule, Mapping):
                days = room.schedule.get("days")
                if isinstance(days, Mapping):
                    try:
                        comfort, setback = self._resolve_comfort_setback(room, present, None, None)
                        _, day_payloads = build_z2m_schedule_payloads(days, comfort, setback)
                    except (SetpointValidationError, ScheduleWriteValidationError) as err:
                        self._respond(
                            action,
                            {"status": "error", "error": str(err), "job_status": "failed"},
                            transaction,
                        )
                        return
            desired_updates = {"mode": "schedule"}
            remove_keys = ("setpoint",)
            prog_mode = "schedule_with_preheat" if preheat else "schedule"

        self._capture_baselines(present)
        with self._lock:
            try:
                with self._edge_batch_locked(undo=True):
                    self._change_mode_locked(room.room_id, desired_updates, remove_keys)
            except OSError as err:
                self._refuse_not_stored(action, err, transaction)
                return
            hold = self._store.open_hold(room.room_id)
            if hold is not None:
                # An explicit mode wins over a hold. The hold pass is then the only one to write
                # the heads: a job of its own could send an older mode after them.
                day_payloads = []
                self._begin_return_locked(hold, "superseded", self._wall_now())
            self._reconcile.reset_room(room.room_id)
            if mode == "schedule" and day_payloads:
                self._schedule_jobs[room.room_id] += 1
        if hold is not None:
            self._run_holds(self._now(), self._wall_now())
        self.republish()

        if mode == "schedule" and day_payloads:
            self._spawn_job(
                "mode",
                room.room_id,
                self._run_schedule_job,
                action,
                room.room_id,
                present,
                absent,
                day_payloads,
                prog_mode,
                True,
                transaction,
            )
            return

        self._spawn_job(
            "mode",
            room.room_id,
            self._run_pause_or_mode_job,
            action,
            room.room_id,
            present,
            absent,
            mode,
            hold_setpoint,
            prog_mode,
            transaction,
            hold is None,
        )

    def _run_pause_or_mode_job(
        self,
        action: str,
        room_id: str,
        present: list[DanfossDevice],
        absent: list[str],
        mode: str,
        hold_setpoint: float | None,
        prog_mode: str,
        transaction: Any,
        write: bool = True,
    ) -> None:
        want_schedule = mode == "schedule"

        def _write_head(dev: DanfossDevice) -> None:
            if not write:
                return  # the hold pass writes, this job only waits for the answer
            out: dict[str, Any] = {"programming_operation_mode": prog_mode}
            if hold_setpoint is not None:
                out["occupied_heating_setpoint"] = float(hold_setpoint)
            self._note_request_write(dev, room_id)
            self._publish_payload(dev, out)

        def _confirm_head(dev: DanfossDevice) -> tuple[str, str | None]:
            def _ok(cur: DanfossDevice) -> bool:
                if cur.schedule_active is not want_schedule:
                    return False
                if hold_setpoint is not None:
                    return (
                        cur.setpoint is not None
                        and abs(cur.setpoint - hold_setpoint) <= _SETPOINT_MATCH_C
                    )
                return True

            return self._wait_confirm(
                dev,
                _ok,
                lambda cur: (
                    f"reported schedule_active={cur.schedule_active}, setpoint={cur.setpoint}"
                ),
                require_fresh=not write,
            )

        heads = run_head_write_loop(
            present, write_fn=_write_head, confirm_fn=_confirm_head, retries=self._setpoint_retries
        )
        for addr in absent:
            heads.append(
                HeadWriteResult(
                    address=addr,
                    friendly=addr,
                    status=HEAD_UNREACHABLE,
                    detail="member not reported by the bridge",
                )
            )
        reply: dict[str, Any] = {
            "status": "ok",
            "job_status": _job_status(heads),
            "room_id": room_id,
            "mode": mode,
            "programming_operation_mode": prog_mode,
            "heads": [h.to_dict() for h in heads],
        }
        if action in _SCHEDULE_RESTORE_ACTIONS:
            reply["data"] = {"target": {"type": "room", "id": room_id}, "restored": True}
        self._respond(action, reply, transaction)
        self.republish()

    # --- Stage 5: room-wide settings fan-out ---------------------------------------------------

    def _on_set_settings(self, raw: str | bytes) -> None:
        parsed = self._parse_armed_room_request(_SETTINGS_ACTION, raw, "room settings")
        if parsed is None:
            return
        payload, transaction, room = parsed
        present, absent = self._split_members(room)

        raw_settings = payload.get("settings")
        if raw_settings is None:
            raw_settings = {
                k: v for k, v in payload.items() if k not in ("room_id", "target", "transaction")
            }

        try:
            cleaned = validate_room_settings(raw_settings, present, current_desired=room.desired)
        except SettingsValidationError as err:
            self._respond(
                _SETTINGS_ACTION,
                {"status": "error", "error": str(err), "job_status": "failed"},
                transaction,
            )
            return

        if "preheat" in cleaned and self._refuse_while_held(_SETTINGS_ACTION, room, transaction):
            return

        self._capture_baselines(present)
        with self._lock:
            updated_room = self._store.update_desired(room.room_id, cleaned)
            self._reconcile.reset_room(room.room_id)
        self.republish()

        self._spawn_job(
            "settings",
            room.room_id,
            self._run_settings_job,
            updated_room,
            cleaned,
            present,
            absent,
            transaction,
        )

    def _run_settings_job(
        self,
        room: CoordinatorRoom,
        cleaned: dict[str, Any],
        present: list[DanfossDevice],
        absent: list[str],
        transaction: Any,
        action: str = _SETTINGS_ACTION,
    ) -> None:
        in_schedule_mode = str(room.desired.get("mode") or "schedule").strip().lower() == "schedule"

        def _head_payload(dev: DanfossDevice) -> dict[str, Any]:
            drifts = set(member_drift_keys(room, dev))
            kw: dict[str, Any] = {}
            if "child_lock" in cleaned and (dev.child_lock is None or "child_lock" in drifts):
                kw["child_lock"] = cleaned["child_lock"]
            if "window_detection" in cleaned and (
                dev.window_detection is None or "window_detection" in drifts
            ):
                kw["window_detection"] = cleaned["window_detection"]
            if "min_setpoint" in cleaned and (dev.min_setpoint is None or "min_setpoint" in drifts):
                kw["min_setpoint"] = cleaned["min_setpoint"]
            if "max_setpoint" in cleaned and (dev.max_setpoint is None or "max_setpoint" in drifts):
                kw["max_setpoint"] = cleaned["max_setpoint"]
            if (
                "preheat" in cleaned
                and in_schedule_mode
                and (dev.preheat is None or "preheat" in drifts)
            ):
                kw["preheat"] = cleaned["preheat"]
            for key in ("exercise_day", "exercise_time"):
                if key in cleaned and (getattr(dev, key) is None or key in drifts):
                    kw[key] = cleaned[key]
            return encode_z2m_set_command(**kw) if kw else {}

        def _head_matches(cur: DanfossDevice) -> bool:
            if "child_lock" in cleaned and cur.child_lock is not cleaned["child_lock"]:
                return False
            if (
                "window_detection" in cleaned
                and cur.window_detection is not cleaned["window_detection"]
            ):
                return False
            if "min_setpoint" in cleaned and (
                cur.min_setpoint is None or abs(cur.min_setpoint - cleaned["min_setpoint"]) > 0.1
            ):
                return False
            if "max_setpoint" in cleaned and (
                cur.max_setpoint is None or abs(cur.max_setpoint - cleaned["max_setpoint"]) > 0.1
            ):
                return False
            if any(
                key in cleaned and getattr(cur, key) != cleaned[key]
                for key in ("exercise_day", "exercise_time")
            ):
                return False
            return not (
                "preheat" in cleaned and in_schedule_mode and cur.preheat is not cleaned["preheat"]
            )

        heads: list[HeadWriteResult] = []
        for dev in present:
            cmd = _head_payload(dev)
            if not cmd:
                # §5.8: nothing sent when the reported value already matches.
                heads.append(
                    HeadWriteResult(address=dev.id, friendly=dev.name, status=HEAD_APPLIED)
                )
                continue

            def _write_one(d: DanfossDevice, payload_cmd: dict[str, Any] = cmd) -> None:
                self._publish_payload(d, payload_cmd)

            heads.extend(
                run_head_write_loop(
                    [dev],
                    write_fn=_write_one,
                    confirm_fn=lambda d: self._wait_confirm(
                        d,
                        _head_matches,
                        lambda cur: "reported head settings do not match target",
                    ),
                    retries=self._setpoint_retries,
                )
            )
        for addr in absent:
            heads.append(
                HeadWriteResult(
                    address=addr,
                    friendly=addr,
                    status=HEAD_UNREACHABLE,
                    detail="member not reported by the bridge",
                )
            )
        reply = {
            "status": "ok",
            "job_status": _job_status(heads),
            "room_id": room.room_id,
            "settings": cleaned,
            "heads": [h.to_dict() for h in heads],
        }
        self._respond(action, reply, transaction)
        self.republish()

    def _start_pending_settings_job(
        self, room: CoordinatorRoom, members: list[DanfossDevice]
    ) -> None:
        """Send a new room's stored settings (site defaults) to its heads, once (§5.8 path)."""
        cleaned = {k: v for k, v in room.desired.items() if k in ROOM_SETTING_KEYS}
        if room.schedule is None:
            # ``preheat`` is a programming mode: sent now it would switch a freshly paired head to
            # its factory schedule. It stays in ``desired``; the next set-schedule applies it.
            cleaned.pop("preheat", None)
        if not cleaned:
            return
        _LOGGER.info(
            "room coordinator: room %s armed and online, sending its settings %s",
            room.room_id,
            sorted(cleaned),
        )
        self._capture_baselines(members)
        self._spawn_job(
            "apply-defaults",
            room.room_id,
            self._run_settings_job,
            room,
            cleaned,
            members,
            [],
            None,
            _APPLY_DEFAULTS_ACTION,
        )

    # --- bounded holds (``docs/room-hold.md``) ---------------------------------------------------

    def _check_not_held(self, room_ids: Iterable[str]) -> None:
        for rid in room_ids:
            hold = self._store.open_hold(rid)
            if hold is not None:
                raise RoomStoreError(
                    f"room {rid!r} has an open hold ({hold.hold_id}, {hold.state}): release it "
                    "(room/release-hold) and wait until it is closed (nothing was changed)"
                )

    def _refuse_while_held(self, action: str, room: CoordinatorRoom, transaction: Any) -> bool:
        try:
            with self._lock:
                self._check_not_held([room.room_id])
        except RoomStoreError as err:
            self._respond(
                action, {"status": "error", "error": str(err), "job_status": "failed"}, transaction
            )
            return True
        return False

    def _room_busy(self, room_id: str) -> bool:
        """A write job is running (or about to start) for ``room_id``. Caller holds the lock."""
        return any(
            rid == room_id and (t.ident is None or t.is_alive())
            for t, rid in self._room_jobs.items()
        )

    def _apply_hold(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Check and store a hold; the pass that follows writes the heads. Caller holds the lock."""
        hold_id = payload.get("hold_id")
        if not isinstance(hold_id, str) or not hold_id.strip():
            raise RoomStoreError("hold_id is required (a unique text)")
        hold_id = hold_id.strip()
        room = self._store.get(_extract_room_id(payload))
        wall = self._wall_now()
        end_raw = payload.get("end")
        if not isinstance(end_raw, str):
            raise RoomStoreError("end is required (ISO-8601 with a UTC offset)")
        end = parse_iso_datetime(end_raw.strip())
        if end.tzinfo is None:
            raise RoomStoreError("end needs a UTC offset, e.g. 2027-01-12T18:00:00+01:00")
        value = payload.get("setpoint")
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < value < 100:
            raise RoomStoreError("setpoint must be a number (°C)")

        known = self._store.find_hold(hold_id)
        if known is not None:
            same = (
                known.room_id == room.room_id
                and known.setpoint == float(value)
                and parse_iso_datetime(known.end) == end
            )
            if not same:
                raise RoomStoreError(f"hold {hold_id!r} already exists with another content")
            return {"hold": known.to_dict(), "duplicate": True}

        if not self._enable_holds:
            raise _RequestClosed("room/hold is closed (closed by default; set enable_holds)")
        if room.room_id not in self._armed_rooms:
            raise _RequestClosed(f"room {room.room_id!r} is not armed (closed by default)")
        if end <= wall:
            raise RoomStoreError("end is already past")
        if (end - wall).total_seconds() > self._hold_max_duration_s:
            raise RoomStoreError(f"a hold lasts at most {self._hold_max_duration_s:g} s")
        self._check_not_held([room.room_id])
        if self._room_busy(room.room_id):
            raise RoomStoreError("a write is still running for this room: try again later")
        mode = str(room.desired.get("mode") or "schedule").strip().lower()
        if mode != "schedule":
            raise RoomStoreError(f"the room is in {mode} mode: a hold needs a room on its schedule")
        if not (room.schedule or {}).get("days"):
            raise RoomStoreError("no schedule is stored for this room: nothing to go back to")
        members = [self._for_hold(dev) for dev in self._members_of(room.members)]
        if not members or len(members) != len(room.members):
            raise RoomStoreError("not every head of the room is reported by the bridge")
        for dev in members:
            if not dev.online:
                raise RoomStoreError(f"head {dev.name!r} is offline")
            if dev.schedule_active is not True:
                raise RoomStoreError(f"head {dev.name!r} does not report that it is on schedule")
        try:
            setpoint = validate_setpoint(value, members)
        except SetpointValidationError as err:
            raise RoomStoreError(str(err)) from err

        hold = RoomHold(
            hold_id=hold_id,
            room_id=room.room_id,
            setpoint=setpoint,
            start=wall.isoformat(timespec="seconds"),
            end=end.isoformat(),
            members=room.members,
            heads={normalize_address(a): "pose" for a in room.members},
        )
        self._store.add_hold(hold)
        _LOGGER.info(
            "room coordinator: hold %s, room %s at %s until %s",
            hold_id,
            room.room_id,
            setpoint,
            hold.end,
        )
        return {"hold": hold.to_dict()}

    def _apply_release_hold(self, payload: dict[str, Any]) -> dict[str, Any]:
        """End a hold; repeating it changes nothing. Caller holds the lock."""
        hold_id = str(payload.get("hold_id") or "").strip()
        if not hold_id:
            raise RoomStoreError("hold_id is required")
        hold = self._store.find_hold(hold_id)
        if hold is None:
            return {"hold_id": hold_id, "known": False}
        wall = self._wall_now()
        if payload.get("abandon") is True and hold.state != "closed":
            _LOGGER.warning("room coordinator: hold %s abandoned, heads %s", hold_id, hold.heads)
            hold = self._close_hold_locked(hold, "abandoned", wall)
        elif hold.state == "active":
            hold = self._begin_return_locked(hold, "released", wall)
        return {"hold_id": hold_id, "known": True, "hold": hold.to_dict()}

    def _save_holds_locked(self, holds: Iterable[RoomHold], drop: Iterable[str] = ()) -> None:
        """Record progress. A full disk must not stop a return: it only costs a repeated one."""
        try:
            self._store.update_holds(holds, drop=drop)
        except OSError:
            _LOGGER.exception("room coordinator: hold progress not saved")

    def _begin_return_locked(self, hold: RoomHold, reason: str, wall: datetime) -> RoomHold:
        """Owe every head of an open hold what must apply now. Caller holds the lock."""
        room = self._store.get(hold.room_id)
        if str(room.desired.get("mode") or "schedule").strip().lower() == "schedule":
            try:
                room = self._store.update_desired(
                    hold.room_id, {"mode": "schedule"}, remove_keys=("setpoint",)
                )
            except OSError:
                _LOGGER.exception("room coordinator: room %s not saved", hold.room_id)
                room = self._store.get(hold.room_id)
        hold = replace(
            hold,
            state="returning",
            reason=hold.reason if hold.state == "returning" else reason,
            target=return_target(room),
            returning_since=hold.returning_since or wall.isoformat(timespec="seconds"),
            heads=dict.fromkeys(hold.heads, "owed"),
        )
        self._holds.restart_heads(hold.hold_id)
        self._save_holds_locked([hold])
        _LOGGER.info("room coordinator: hold %s, heads to return (%s)", hold.hold_id, reason)
        return hold

    def _close_hold_locked(self, hold: RoomHold, reason: str, wall: datetime) -> RoomHold:
        hold = replace(
            hold, state="closed", reason=reason, closed_at=wall.isoformat(timespec="seconds")
        )
        self._holds.forget(hold.hold_id)
        self._hold_warned.discard(hold.hold_id)
        self._reconcile.reset_room(hold.room_id)
        self._save_holds_locked([hold])
        _LOGGER.info("room coordinator: hold %s closed (%s)", hold.hold_id, reason)
        return hold

    def _run_holds(self, mono: float, wall: datetime) -> None:
        """One pass over the holds: decide, save, then write. Never raises."""
        try:
            with self._hold_pass:
                with self._lock:
                    writes = self._plan_holds_locked(mono, wall)
                for write in writes:
                    if write.read:
                        self._request_head_state(write.dev)
                    for payload in write.payloads:
                        self._publish_payload(write.dev, payload)
        except Exception:
            _LOGGER.exception("room coordinator: hold pass failed, next try at the next tick")

    def _hold_blocked_locked(self, hold: RoomHold, armed_rooms: frozenset[str]) -> str | None:
        if all(room.room_id != hold.room_id for room in self._store.rooms()):
            return "room unknown"
        return None if hold.room_id in armed_rooms else "room not armed"

    def _note_held_locked(self, addr: str, dev: DanfossDevice) -> None:
        for hold in self._store.holds():
            updated = self._holds.note_report(
                hold, addr, self._for_hold(dev), self._state_seq.get(addr, 0)
            )
            if updated is not None:
                self._save_holds_locked([updated])
        for transition in self._store.transitions():
            if transition.heads.get(addr) in transition.PENDING:
                self._holds.note_transition_report(
                    transition,
                    self._store.get(transition.room_id),
                    addr,
                    self._for_hold(dev),
                    self._state_seq.get(addr, 0),
                    self._wall_now(),
                )

    def _plan_holds_locked(self, mono: float, wall: datetime) -> list[HeadWrite]:
        writes: list[HeadWrite] = []
        generation = self._transport_generation()
        if generation != self._hold_generation or self._transport_connected() is False:
            # Before anything is judged: states replayed by the broker are not answers.
            self._hold_generation = generation
            self._holds.link_restored()
        budget = checks = HOLD_HEADS_PER_PASS  # apart: a head that never answers delays no write
        expired = [h.hold_id for h in self._store.holds() if is_expired(h, wall)]
        if expired:
            self._save_holds_locked([], drop=expired)
        for hold in sorted(self._store.holds(), key=return_first):
            if hold.state == "closed":
                continue
            try:
                planned = self._plan_hold_locked(hold, mono, wall, budget)
            except Exception:
                # One broken hold must not keep the other rooms from their return.
                _LOGGER.exception("room coordinator: hold %s not followed", hold.hold_id)
                continue
            writes.extend(planned)
            budget -= sum(1 for w in planned if not w.read)
        for transition in self._store.transitions():
            try:
                planned = self._plan_transition_locked(transition, mono, wall, budget, checks)
            except Exception:
                _LOGGER.exception("room coordinator: room %s not followed", transition.room_id)
                continue
            writes.extend(planned)
            budget -= sum(1 for w in planned if not w.read)
            checks -= sum(1 for w in planned if w.check)
        return writes

    def _plan_hold_locked(
        self, hold: RoomHold, mono: float, wall: datetime, budget: int
    ) -> list[HeadWrite]:
        if self._hold_blocked_locked(hold, self._armed_rooms) != "room unknown":
            reason = (
                self._holds.end_reason(hold, now=mono, wall=wall, enabled=self._enable_holds)
                if hold.state == "active"
                else ""
            )
            if reason:
                hold = self._begin_return_locked(hold, reason, wall)
        overdue = self._holds.is_overdue(hold, now=mono, wall=wall)
        blocked = self._hold_blocked_locked(hold, self._armed_rooms)
        if (overdue or blocked) and hold.hold_id not in self._hold_warned:
            self._hold_warned.add(hold.hold_id)
            _LOGGER.warning(
                "room coordinator: hold %s (%s), room %s: %s, heads %s",
                hold.hold_id,
                hold.state,
                hold.room_id,
                blocked or "not back yet",
                hold.heads,
            )
        if blocked or self._transport_connected() is False:
            return []
        updated, planned = self._holds.evaluate(
            hold,
            self._store.get(hold.room_id),
            {a: self._for_hold(d) for a, d in self._fleet.items()},
            self._state_seq,
            now=mono,
            wall=wall,
            budget=budget,
        )
        if updated is not hold:
            self._save_holds_locked([updated])
        if updated.state == "returning" and set(updated.heads.values()) <= {"returned"}:
            self._close_hold_locked(updated, updated.reason, wall)
        return planned

    def _request_head_state(self, dev: DanfossDevice) -> None:
        with self._lock:
            friendly = self._addr_to_friendly.get(normalize_address(dev.id), dev.name)
        self._tx.publish(
            f"{self._source}/{friendly}/get",
            json.dumps({"programming_operation_mode": "", "occupied_heating_setpoint": ""}),
            retain=False,
        )

    # --- Stage 7: holidays ---------------------------------------------------------------------

    def _reconcile_holidays(self, wall_now: datetime) -> bool:
        """Apply missed or current start/end holiday edges to armed rooms (§5.4).

        A room armed while its holiday is already active (``room/arm``, or members reported late)
        joins it at the next pass: the rooms applied are the keys of ``saved_modes``. Only those
        leave it at the end edge.

        Only records what each head owes (:class:`RoomTransition`); the caller runs the hold pass
        that writes it once the lock is released. Returns ``True`` when any state changed.
        """
        changed = False

        with self._lock:
            for hol in self._store.holidays():
                try:
                    start_dt = parse_iso_datetime(hol.start, default_tz=wall_now.tzinfo)
                    end_dt = parse_iso_datetime(hol.end, default_tz=wall_now.tzinfo)
                except HolidayValidationError:
                    continue
                running = start_dt <= wall_now < end_dt
                try:
                    # One write per holiday. A start that cannot be stored waits, as nothing would
                    # end it after a restart; a full disk never holds back an end.
                    with self._edge_batch_locked(undo=running):
                        if running:
                            changed |= self._start_holiday_locked(hol, wall_now)
                        elif wall_now >= end_dt and hol.active:
                            # A head not reported yet, or a room not armed now, is owed it too.
                            for rid in hol.room_ids:
                                if rid in hol.saved_modes:
                                    self._leave_holiday_locked(rid, hol, wall_now)
                            self._store.update_holiday_state(hol.holiday_id, active=False)
                            changed = True
                except OSError as err:
                    _LOGGER.error(
                        "room coordinator: holiday %s cannot be stored (%s): %s",
                        hol.holiday_id,
                        "its start waits" if running else "its end is applied all the same",
                        err,
                    )
        return changed

    def _start_holiday_locked(self, hol: CoordinatorHoliday, wall_now: datetime) -> bool:
        """Put the armed rooms not yet in ``hol`` on it. Caller holds the lock."""
        saved = dict(hol.saved_modes)
        any_armed = False
        for rid in hol.room_ids:
            if rid not in self._armed_rooms:
                continue
            if hol.active and rid in hol.saved_modes:
                continue  # already in the holiday
            try:
                room = self._store.get(rid)
            except RoomStoreError:
                continue
            if room.members and not self._members_of(room.members):
                # Wait for bridge/devices to report members before flipping active.
                continue
            any_armed = True
            saved.setdefault(rid, str(room.desired.get("mode") or "schedule"))
            if self._other_running_holiday(
                rid, hol.holiday_id, wall_now
            ) is None or not self._held_at(room, hol.temperature):
                self._enter_holiday_locked(room, hol.temperature, wall_now)
        if any_armed:
            self._store.update_holiday_state(hol.holiday_id, active=True, saved_modes=saved)
        return any_armed

    @staticmethod
    def _held_at(room: CoordinatorRoom, temperature: float) -> bool:
        """Whether ``room`` is already held on a holiday at ``temperature``."""
        desired = room.desired
        return desired.get("mode") == "holiday" and desired.get("setpoint") == temperature

    def _other_running_holiday(
        self, room_id: str, holiday_id: str, wall_now: datetime
    ) -> CoordinatorHoliday | None:
        """Another holiday than ``holiday_id`` holding ``room_id`` now. Caller holds the lock."""
        for hol in self._store.holidays():
            if hol.holiday_id == holiday_id or not hol.active:
                continue
            if room_id not in hol.room_ids or room_id not in hol.saved_modes:
                continue
            try:
                end_dt = parse_iso_datetime(hol.end, default_tz=wall_now.tzinfo)
            except HolidayValidationError:
                continue
            if wall_now < end_dt:
                return hol
        return None

    def _enter_holiday_locked(
        self, room: CoordinatorRoom, temperature: float, wall: datetime
    ) -> None:
        """Every head of ``room`` owes the holiday ``temperature``. Caller holds the lock."""
        self._begin_transition_locked(
            replace(room, desired={**room.desired, "mode": "holiday", "setpoint": temperature}),
            temperature,
            wall,
        )

    def _leave_holiday_locked(self, room_id: str, hol: CoordinatorHoliday, wall: datetime) -> None:
        """Take ``room_id`` out of ``hol``: to another running holiday, else its schedule.

        A room set to manual or pause meanwhile goes back to its schedule too: left there, it could
        still be cold at the reopening. In one already back on its schedule by a request, the
        heads are read first: see :meth:`_check_schedule_locked`.
        """
        try:
            room = self._store.get(room_id)
        except RoomStoreError:
            return
        mode = room.desired.get("mode")
        other = self._other_running_holiday(room_id, hol.holiday_id, wall)
        if other is not None:
            if mode == "holiday" and not self._held_at(room, other.temperature):
                self._enter_holiday_locked(room, other.temperature, wall)
            return
        if mode == "schedule":
            self._check_schedule_locked(room, hol, wall)
            return
        held = room.desired.get("setpoint")
        desired = {**room.desired, "mode": "schedule"}
        desired.pop("setpoint", None)
        self._begin_transition_locked(
            replace(room, desired=desired),
            float(held) if isinstance(held, (int, float)) else hol.temperature,
            wall,
        )

    def _check_schedule_locked(
        self, room: CoordinatorRoom, hol: CoordinatorHoliday, wall: datetime
    ) -> None:
        """``room`` is already back on its schedule when it leaves ``hol``: its heads may not be.

        Only the request that takes a room out of a holiday is followed; a later one, or one sent by
        an older version, may have been missed. Each head is read, and written only if needed. A
        ``set-setpoint`` asked during the holiday ends with it, as in the other modes.
        """
        if self._store.open_hold(room.room_id) is not None:
            return  # its return takes every head to the schedule
        room = replace(room, desired={k: v for k, v in room.desired.items() if k != "setpoint"})
        owed = self._store.transition(room.room_id)
        self._begin_transition_locked(room, hol.temperature, wall)
        begun = self._store.transition(room.room_id)
        if begun is None:
            return
        before = owed.heads if owed is not None else {}
        heads = {a: "owed" if before.get(a) == "owed" else "check" for a in begun.heads}
        since = owed.returning_since if owed is not None else begun.returning_since
        self._store.update_transition(replace(begun, heads=heads, returning_since=since))

    def _begin_transition_locked(
        self, room: CoordinatorRoom, leaving: float, wall: datetime
    ) -> None:
        """Store what ``room`` becomes and the heads that owe it; the hold pass writes them."""
        self._edges_begun.append(room.room_id)
        if self._store.open_hold(room.room_id) is not None or not room.members:
            # The return of the hold takes the heads to ``desired``.
            self._store.update_desired(room.room_id, room.desired, remove_keys=("mode", "setpoint"))
            return
        transition = RoomTransition.begin(
            room,
            leaving=leaving,
            target=transition_target(room),
            since=wall.isoformat(timespec="seconds"),
        )
        self._store.begin_transition(transition, room)

    @contextlib.contextmanager
    def _edge_batch_locked(self, *, undo: bool) -> Iterator[None]:
        """One write for the edges decided inside. Always used around ``_begin_transition_locked``.

        The progress of the heads starts again only for an edge that is kept: one that is undone at
        every pass must not make the previous one start again each time.
        """
        self._edges_begun.clear()
        kept = not undo
        try:
            with self._store.batch(undo=undo):
                yield
            kept = True
        finally:
            for room_id in self._edges_begun if kept else ():
                self._reconcile.reset_room(room_id)
                transition = self._store.transition(room_id)
                if transition is not None:
                    self._holds.forget(transition.hold_id)
                    self._hold_warned.discard(transition.hold_id)
                    _LOGGER.info(
                        "room coordinator: room %s, heads owed %s", room_id, transition.target
                    )
            self._edges_begun.clear()

    def _change_mode_locked(
        self, room_id: str, changes: Mapping[str, Any], remove_keys: Iterable[str] = ()
    ) -> None:
        """Store a mode asked by a request, inside a batch. Caller holds the lock.

        Out of a holiday, every head owes it: a head that misses the request would keep the holiday
        setpoint until the end. A later mode request is not followed; the end makes up for it.
        """
        room = self._store.get(room_id)
        if (
            room.desired.get("mode") != "holiday"
            or changes.get("mode") == "holiday"
            or self._store.open_hold(room_id) is not None
        ):
            room = self._store.update_desired(room_id, changes, remove_keys=remove_keys)
            owed = self._store.transition(room_id)
            if owed is not None and owed.target != transition_target(room):
                # Now, not at the next pass: it would forget what the job of the request wrote.
                self._store.update_transition(owed.retarget(transition_target(room)))
                self._holds.restart_heads(owed.hold_id)
            return
        held = room.desired.get("setpoint")
        desired = {k: v for k, v in room.desired.items() if k not in set(remove_keys)}
        self._begin_transition_locked(
            replace(room, desired={**desired, **changes}),
            float(held) if isinstance(held, (int, float)) else 0.0,
            self._wall_now(),
        )

    def _note_request_write(self, dev: DanfossDevice, room_id: str) -> None:
        """Called by a job right before it writes the mode of a head."""
        addr = normalize_address(dev.id)
        with self._lock:
            owed = self._store.transition(room_id)
            if owed is not None and owed.heads.get(addr) == "owed":
                self._holds.note_request_write(
                    owed.hold_id, addr, self._state_seq.get(addr, 0), self._now()
                )

    def _refuse_not_stored(self, action: str, err: OSError, transaction: Any) -> None:
        self._respond(
            action,
            {
                "status": "error",
                "error": f"the request cannot be stored: {err} (nothing was changed)",
                "job_status": "failed",
            },
            transaction,
        )

    def _transition_blocked_locked(self, transition: RoomTransition) -> str | None:
        """Why the heads are not written now. A return goes on with ``enable_holidays`` off."""
        if transition.room_id not in self._armed_rooms:
            return "room not armed"
        room = self._store.get(transition.room_id)
        if not self._enable_holidays and room.desired.get("mode") == "holiday":
            return "holidays off"
        return None

    def _transition_view_locked(
        self, transition: RoomTransition, mono: float, wall: datetime
    ) -> dict[str, Any]:
        return {
            "to": str(self._store.get(transition.room_id).desired.get("mode") or "schedule"),
            "since": transition.returning_since,
            "overdue": self._holds.is_overdue(transition, now=mono, wall=wall),
            "blocked": self._transition_blocked_locked(transition),
            "heads_owed": [
                a
                for a in transition.members
                if transition.heads.get(normalize_address(a)) in transition.PENDING
            ],
        }

    def _plan_transition_locked(
        self, transition: RoomTransition, mono: float, wall: datetime, budget: int, checks: int
    ) -> list[HeadWrite]:
        room = self._store.get(transition.room_id)
        members = {normalize_address(a) for a in room.members}
        if not transition.heads.keys() <= members:
            # A head taken out of the room is no longer ours to write.
            transition = replace(
                transition,
                members=tuple(a for a in transition.members if normalize_address(a) in members),
                heads={a: p for a, p in transition.heads.items() if a in members},
            )
            self._save_transition_locked(transition)
        if set(transition.heads.values()) <= {"returned"}:
            self._close_transition_locked(transition)
            return []
        blocked = self._transition_blocked_locked(transition)
        overdue = self._holds.is_overdue(transition, now=mono, wall=wall)
        if (overdue or blocked) and transition.hold_id not in self._hold_warned:
            self._hold_warned.add(transition.hold_id)
            _LOGGER.warning(
                "room coordinator: holiday change of room %s: %s, heads %s",
                transition.room_id,
                blocked or "not confirmed yet",
                transition.heads,
            )
        if blocked or self._transport_connected() is False:
            return []
        if self._room_busy(transition.room_id):
            budget = checks = 0  # a request is writing this room: only read back what it wrote
        updated, planned = self._holds.evaluate(
            transition,
            room,
            {a: self._for_hold(d) for a, d in self._fleet.items()},
            self._state_seq,
            now=mono,
            wall=wall,
            budget=budget,
            checks=checks,
        )
        if set(updated.heads.values()) <= {"returned"}:
            self._close_transition_locked(updated)
        elif updated is not transition:
            self._save_transition_locked(updated)
        return planned

    def _save_transition_locked(self, transition: RoomTransition) -> None:
        """Record progress. A full disk must not stop a return: it only costs a repeated one."""
        try:
            self._store.update_transition(transition)
        except OSError:
            _LOGGER.exception("room coordinator: holiday progress not saved")

    def _close_transition_locked(self, transition: RoomTransition) -> None:
        self._holds.forget(transition.hold_id)
        self._hold_warned.discard(transition.hold_id)
        self._reconcile.reset_room(transition.room_id)
        try:
            self._store.drop_transition(transition.room_id)
        except OSError:
            _LOGGER.exception("room coordinator: holiday progress not saved")
        _LOGGER.info("room coordinator: room %s, every head confirmed", transition.room_id)

    # --- store-only & holiday requests ---------------------------------------------------------

    def _handle_request(self, action: str, raw: str | bytes) -> dict[str, Any]:
        try:
            payload = json.loads(_as_text(raw)) if raw else {}
            if not isinstance(payload, dict):
                raise RoomStoreError("request payload must be a JSON object")
        except (ValueError, UnicodeDecodeError) as err:
            return {"status": "error", "error": f"invalid JSON: {err}"}

        transaction = payload.get("transaction")
        try:
            data = self._apply_request(action, payload)
        except _RequestClosed as err:
            reply: dict[str, Any] = {"status": "closed", "error": str(err)}
        except (RoomStoreError, HolidayValidationError) as err:
            reply = {"status": "error", "error": str(err)}
        else:
            reply = {"status": "ok", **data}
            if action in _HOLD_ACTIONS or action in ("holiday/set", "holiday/cancel"):
                self._run_holds(self._now(), self._wall_now())
            if (
                action == "refresh"
                or action in _ROOM_STORE_ACTIONS
                or action.startswith("holiday/")
                or action in _HOLD_ACTIONS
            ):
                self.republish(force=action == "refresh")
        if transaction is not None:
            reply["transaction"] = transaction
        return reply

    def _apply_request(self, action: str, payload: dict[str, Any]) -> dict[str, Any]:
        if action == "refresh":
            return {"refreshed": True}
        with self._lock:
            if action == "room/create":
                settings = self._room_create_settings(payload)
                room = self._store.create(
                    name=str(payload.get("name") or ""),
                    prefix=str(payload.get("prefix") or self._source),
                    members=payload.get("members") or [],
                    sensor=payload.get("sensor"),
                    home_id=payload.get("home_id"),
                    room_id=payload.get("room_id"),
                    desired=settings,
                    settings_pending=bool(settings),
                    home_name=_extract_home_name(payload),
                )
                return {"room": room.to_dict(), "settings": settings}
            if action == "room/rename":
                room = self._store.rename(_extract_room_id(payload), str(payload.get("name") or ""))
                return {"room": room.to_dict()}
            if action == _HOLD_ACTION:
                return self._apply_hold(payload)
            if action == _RELEASE_HOLD_ACTION:
                return self._apply_release_hold(payload)
            if action == "room/set-members":
                self._check_not_held([_extract_room_id(payload)])
                room = self._store.set_members(
                    _extract_room_id(payload), payload.get("members") or []
                )
                return {"room": room.to_dict()}
            if action == "room/set-sensor":
                room = self._store.set_sensor(_extract_room_id(payload), payload.get("sensor"))
                return {"room": room.to_dict()}
            if action == "room/set-home":
                home_id = _extract_home_id(payload)
                home_name = _extract_home_name(payload)
                rooms = self._store.set_home(_extract_room_ids(payload), home_id, home_name)
                result: dict[str, Any] = {
                    "room_ids": [r.room_id for r in rooms],
                    "home_id": home_id,
                }
                if home_name is not None:
                    result["home_name"] = home_name
                return result
            if action == "room/delete":
                rid = _extract_room_id(payload)
                self._check_not_held([rid])
                self._store.delete(rid)
                self._telemetry.drop_room(rid)
                self._reconcile.reset_room(rid)
                self._windows.drop_room(rid)
                return {"room_id": rid}
            if action == "room/arm":
                return self._apply_arm(payload)
            if action == "room/disarm":
                return self._apply_disarm(payload)
            if action == "holiday/list":
                return {"holidays": [h.to_dict() for h in self._store.holidays()]}
            if action == "holiday/set":
                return self._apply_holiday_set(payload)
            if action == "holiday/cancel":
                return self._apply_holiday_cancel(payload)
        raise RoomStoreError(f"unsupported request {action!r}")

    def _room_create_settings(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        """Site defaults (unless ``apply_defaults`` is false) overridden by ``settings``.

        Validated before the room is created: a bad override creates nothing. No head is written
        here; the settings are sent once the room is armed and its members online.
        """
        apply_defaults = payload.get("apply_defaults", True)
        if not isinstance(apply_defaults, bool):
            raise RoomStoreError("apply_defaults must be a boolean")
        overrides = payload.get("settings")
        if overrides is None:
            overrides = {}
        if not isinstance(overrides, Mapping):
            raise RoomStoreError("settings must be an object")
        merged = {**(self._default_room_settings if apply_defaults else {}), **overrides}
        if not merged:
            return {}
        try:
            return validate_room_settings(merged, [])
        except SettingsValidationError as err:
            raise RoomStoreError(f"invalid room settings: {err}") from err

    def _check_runtime_arming_allowed(self, action: str) -> None:
        if not self._allow_runtime_arming:
            raise _RequestClosed(
                f"{action} is closed: runtime arming is off (closed by default; set the add-on "
                "option allow_runtime_arming, or list the room in armed_rooms)"
            )

    def _holiday_joins(self, room_ids: Iterable[str], wall: datetime) -> dict[str, list[str]]:
        """Holidays inside their window that each room will be put on at the next pass.

        Mirrors :meth:`_reconcile_holidays`: a room listed in a current holiday and not yet in its
        ``saved_modes`` receives the holiday setpoint (only with ``enable_holidays``). Caller
        holds the lock.
        """
        if not self._enable_holidays:
            return {}
        wanted = set(room_ids)
        out: dict[str, list[str]] = {}
        for hol in self._store.holidays():
            try:
                start_dt = parse_iso_datetime(hol.start, default_tz=wall.tzinfo)
                end_dt = parse_iso_datetime(hol.end, default_tz=wall.tzinfo)
            except HolidayValidationError:
                continue
            if not start_dt <= wall < end_dt:
                continue
            for rid in hol.room_ids:
                if rid in wanted and not (hol.active and rid in hol.saved_modes):
                    out.setdefault(rid, []).append(hol.holiday_id)
        return {rid: sorted(hids) for rid, hids in sorted(out.items())}

    def _apply_arm(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Arm existing rooms at run time (persisted); all or nothing. Caller holds the lock."""
        self._check_runtime_arming_allowed("room/arm")
        room_ids = _extract_room_ids(payload)
        for rid in room_ids:
            self._store.get(rid)  # unknown room: nothing is armed
        # A room already armed by the option needs no runtime arming (a no-op, nothing persisted).
        to_arm = [rid for rid in room_ids if rid not in self._option_armed]
        added = self._store.arm(to_arm) if to_arm else []
        for rid in room_ids:
            if rid in added:
                # A fresh start for the loops: no cooldown or window state left from before.
                self._reconcile.reset_room(rid)
                _LOGGER.info("room coordinator: room %s armed at run time", rid)
            else:
                _LOGGER.info(
                    "room coordinator: room %s already armed (%s)", rid, self._armed_source(rid)
                )
        joins = self._holiday_joins(room_ids, self._wall_now())
        if joins:
            _LOGGER.info(
                "room coordinator: armed room(s) join a running holiday at the next pass: %s",
                joins,
            )
        return {
            "room_ids": room_ids,
            "armed": added,
            "unchanged": [rid for rid in room_ids if rid not in added],
            "armed_rooms": sorted(self._armed_rooms),
            # Holiday setpoint writes that leave at the next tick (about tick_interval_s later).
            "joins_active_holidays": joins,
        }

    def _apply_disarm(self, payload: dict[str, Any]) -> dict[str, Any]:
        """Take back runtime armings; all or nothing. Never writes a head (no clean-up)."""
        self._check_runtime_arming_allowed("room/disarm")
        room_ids = _extract_room_ids(payload)
        for rid in room_ids:
            self._store.get(rid)  # unknown room: nothing is disarmed
        from_option = [rid for rid in room_ids if rid in self._option_armed]
        if from_option:
            raise RoomStoreError(
                f"room(s) {from_option} are armed by the add-on option armed_rooms: change the "
                "option to disarm them (nothing was disarmed)"
            )
        on_holiday = sorted(
            f"{rid} ({hol.holiday_id})"
            for hol in self._store.holidays()
            if hol.active
            for rid in room_ids
            if rid in hol.saved_modes and rid in self._store.armed_rooms()
        )
        if on_holiday:
            # Disarmed, the room would keep the holiday setpoint on its heads and in ``desired``
            # after the holiday ends (a room that is not armed is never written).
            raise RoomStoreError(
                f"room(s) {', '.join(on_holiday)} are in a running holiday: cancel the holiday "
                "(holiday/cancel) or wait for its end before disarming (nothing was disarmed)"
            )
        self._check_not_held(room_ids)
        removed = self._store.disarm(room_ids)
        if removed:
            self._state_cv.notify_all()  # a job waiting on a confirmation stops at once
        for rid in removed:
            self._telemetry.drop_room(rid)
            self._reconcile.reset_room(rid)
            self._windows.drop_room(rid)
            _LOGGER.info("room coordinator: room %s disarmed at run time", rid)
        return {
            "room_ids": room_ids,
            "disarmed": removed,
            "unchanged": [rid for rid in room_ids if rid not in removed],
            "armed_rooms": sorted(self._armed_rooms),
        }

    def _apply_holiday_set(self, payload: dict[str, Any]) -> dict[str, Any]:
        wall = self._wall_now()
        known = {r.room_id for r in self._store.rooms()}
        start_s, end_s, temp, room_ids = validate_holiday(
            start=payload.get("start"),
            end=payload.get("end"),
            temperature=payload.get("temperature"),
            room_ids=payload.get("room_ids", payload.get("rooms")),
            known_room_ids=known,
            default_tz=wall.tzinfo,
        )
        name = str(payload.get("name") or "Holiday").strip() or "Holiday"
        holiday_id = str(payload.get("holiday_id") or "").strip() or None
        if holiday_id is None:
            # A creation identical to an existing holiday is a repeated request (a retry after a
            # lost response, or a redelivery without ``transaction``): answer with the existing one.
            for existing in self._store.holidays():
                if (
                    existing.name == name
                    and existing.start == start_s
                    and existing.end == end_s
                    and float(existing.temperature) == float(temp)
                    and set(existing.room_ids) == set(room_ids)
                ):
                    return {"holiday": existing.to_dict(), "duplicate": True}
        before = next((h for h in self._store.holidays() if h.holiday_id == holiday_id), None)
        postponed = wall < parse_iso_datetime(start_s, default_tz=wall.tzinfo)
        ended = wall >= parse_iso_datetime(end_s, default_tz=wall.tzinfo)
        leaving: list[str] = []
        checked: list[str] = []
        retuned: list[str] = []
        if before is not None and before.active:
            # Rooms on this holiday whose heads this edit changes. A room set by hand since (no
            # longer in ``holiday`` mode) is left as it is.
            for rid in before.saved_modes:
                if rid not in known:
                    continue
                mode = self._store.get(rid).desired.get("mode")
                if mode == "schedule" and (postponed or rid not in room_ids):
                    checked.append(rid)  # a head may have missed the request: read, no refusal
                if mode != "holiday":
                    continue
                if postponed or rid not in room_ids:
                    leaving.append(rid)
                elif temp != before.temperature and not ended:
                    retuned.append(rid)
            unseen = [
                rid
                for rid in (*leaving, *retuned)
                if (members := self._store.get(rid).members) and not self._members_of(members)
            ]
            if unseen:
                raise RoomStoreError(
                    f"no head reported yet for room(s) {', '.join(sorted(unseen))}, which this "
                    "change must write to: try again later (nothing was changed)"
                )
        with self._holiday_request_locked():
            hol: CoordinatorHoliday = self._store.upsert_holiday(
                start=start_s,
                end=end_s,
                temperature=temp,
                room_ids=room_ids,
                name=name,
                holiday_id=holiday_id,
            )
            if before is not None:
                running = before.active and not postponed
                self._store.update_holiday_state(
                    hol.holiday_id,
                    active=running,
                    saved_modes={r: m for r, m in before.saved_modes.items() if r in room_ids}
                    if running
                    else {},
                )
            for rid in (*leaving, *checked):
                self._leave_holiday_locked(rid, hol, wall)
            for rid in retuned:
                self._enter_holiday_locked(self._store.get(rid), temp, wall)
        if self._enable_holidays:
            self._reconcile_holidays(wall)
            hol = self._store.get_holiday(hol.holiday_id)
        return {"holiday": hol.to_dict()}

    @contextlib.contextmanager
    def _holiday_request_locked(self) -> Iterator[None]:
        """All the changes of a holiday request in one write, or none and an error."""
        try:
            with self._edge_batch_locked(undo=True):
                yield
        except OSError as err:
            raise RoomStoreError(f"the holiday cannot be stored: {err}") from err

    def _apply_holiday_cancel(self, payload: dict[str, Any]) -> dict[str, Any]:
        hid = str(payload.get("holiday_id") or "").strip()
        if not hid:
            raise RoomStoreError("holiday_id is required")
        hol = self._store.get_holiday(hid)
        wall = self._wall_now()
        with self._holiday_request_locked():
            if hol.active:
                for rid in hol.room_ids:
                    if rid in hol.saved_modes:
                        self._leave_holiday_locked(rid, hol, wall)
            self._store.delete_holiday(hid)
        return {"holiday_id": hid, "cancelled": True}


def _parse_online(text: str) -> bool | None:
    raw = (text or "").strip()
    if not raw:
        return None
    if raw in ("online", "offline"):
        return raw == "online"
    with contextlib.suppress(ValueError):
        obj = json.loads(raw)
        if isinstance(obj, dict) and "state" in obj:
            return str(obj["state"]).lower() == "online"
    return None


# --- CLI / configuration -----------------------------------------------------------------------


@dataclass
class CoordinatorConfig:
    mqtt_host: str = "localhost"
    mqtt_port: int = 1883
    mqtt_username: str | None = None
    mqtt_password: str | None = None
    mqtt_tls: bool = False
    source_prefix: str = DEFAULT_SOURCE_PREFIX
    base_topic: str = DEFAULT_BASE_TOPIC
    store_path: str = "rooms.json"
    heat_demand_valid_s: int = DEFAULT_HEAT_DEMAND_VALID_S
    # Master allowlist, CLOSED BY DEFAULT (§7): a room is written only when its id is listed here.
    armed_rooms: tuple[str, ...] = field(default_factory=tuple)
    # ``room/arm`` / ``room/disarm`` at run time, CLOSED BY DEFAULT; ``armed_rooms`` stays the
    # initial set and is never disarmed by a request.
    allow_runtime_arming: bool = False
    # Site template of room settings merged at ``room/create`` (empty: no template).
    default_room_settings: dict[str, Any] = field(default_factory=dict)
    setpoint_timeout_s: float = DEFAULT_SETPOINT_TIMEOUT_S
    setpoint_retries: int = DEFAULT_SETPOINT_RETRIES
    # Stages 3–7 feature gates, all CLOSED BY DEFAULT.
    feed_external_sensor: bool = False
    mode_change_keeps_schedule: bool = False
    reconcile_drift: bool = False
    feed_load_mean: bool = False
    enable_holidays: bool = False
    enable_holds: bool = False
    hold_max_duration_s: float = DEFAULT_HOLD_MAX_DURATION_S
    propagate_window_open: bool = False
    window_open_max_duration_s: float = WINDOW_OPEN_MAX_DURATION_S
    # Reads (``/get``) heads that may have restarted; never writes. Off by default.
    detect_schedule_loss: bool = False
    # Reads the seven days back after a schedule write; never writes. Off by default.
    verify_schedule_writes: bool = False
    # Writes ``schedule_<day>`` where the head exposes it. Off by default.
    schedule_day_writes: bool = False
    tick_interval_s: float = DEFAULT_TICK_INTERVAL_S
    max_writes_per_tick: int = 0
    # Boiler relay shadow mode: read only (no write path), so ON by default.
    relay_shadow: bool = True
    relay_shadow_source: str = DEFAULT_RELAY_SHADOW_SOURCE
    relay_shadow_variants: tuple[RelayRule, ...] = DEFAULT_RULES
    relay_shadow_input_stale_s: float = DEFAULT_INPUT_STALE_S
    relay_shadow_lag_tolerance_s: float = DEFAULT_LAG_TOLERANCE_S
    # Boiler relays on Zigbee2MQTT (read only), and their drive stage, CLOSED BY DEFAULT.
    relays_z2m: tuple[Z2mRelayConfig, ...] = ()
    relay_z2m_input_stale_s: float = DEFAULT_Z2M_INPUT_STALE_S
    relay_drive: bool = False
    relay_drive_rule: RelayRule = DEFAULT_DRIVE_RULE
    relay_drive_settings: DriveSettings = field(default_factory=DriveSettings)


def parse_drive_rule(raw: Any) -> RelayRule:
    """The ``relay_drive_rule`` option (object or JSON text) -> the drive rule; default §4.3."""
    if raw in (None, "", {}):
        return DEFAULT_DRIVE_RULE
    if isinstance(raw, str):
        raw = json.loads(raw)
    if not isinstance(raw, Mapping):
        raise ValueError("relay_drive_rule must be an object")
    item = {k: v for k, v in raw.items() if k != "name"}
    defaults = DEFAULT_DRIVE_RULE.as_dict()
    merged = {**defaults, **item, "name": "x"}
    unknown = set(item) - set(defaults)
    if unknown:
        raise ValueError(f"relay_drive_rule: unknown key(s) {sorted(unknown)}")
    rule = parse_rules([merged])[1]
    return RelayRule(DRIVE_RULE_NAME, **rule.as_dict())


def _parse_bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    s = str(value).strip().lower()
    if s in ("1", "true", "yes", "on"):
        return True
    if s in ("0", "false", "no", "off", ""):
        return False
    return default


def load_coordinator_config(
    args: argparse.Namespace,
    options_path: str | Path | None = None,
) -> CoordinatorConfig:
    """Build :class:`CoordinatorConfig` from an add-on ``options.json``, env vars and CLI args."""
    opts: dict[str, Any] = {}
    path = options_path or getattr(args, "options", None)
    if path:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            opts = raw

    def _pick(arg_name: str, opt_key: str, env_key: str, default: Any) -> Any:
        cli_val = getattr(args, arg_name, None)
        if cli_val is not None:
            return cli_val
        if opts.get(opt_key) not in (None, ""):
            return opts[opt_key]
        env_val = os.environ.get(env_key)
        if env_val not in (None, ""):
            return env_val
        return default

    config = CoordinatorConfig(
        mqtt_host=str(_pick("mqtt_host", "mqtt_host", "DANFOSS_MQTT_HOST", "localhost")),
        mqtt_port=int(_pick("mqtt_port", "mqtt_port", "DANFOSS_MQTT_PORT", 1883)),
        mqtt_username=_pick("mqtt_username", "mqtt_username", "DANFOSS_MQTT_USERNAME", None),
        mqtt_password=_pick("mqtt_password", "mqtt_password", "DANFOSS_MQTT_PASSWORD", None),
        mqtt_tls=_parse_bool(_pick("mqtt_tls", "mqtt_tls", "DANFOSS_MQTT_TLS", False)),
        source_prefix=str(
            _pick("source_prefix", "source_prefix", "DANFOSS_SOURCE_PREFIX", DEFAULT_SOURCE_PREFIX)
        ),
        base_topic=str(
            _pick("base_topic", "base_topic", "DANFOSS_ROOMS_BASE_TOPIC", DEFAULT_BASE_TOPIC)
        ),
        store_path=str(_pick("store_path", "store_path", "DANFOSS_ROOMS_STORE", "rooms.json")),
        heat_demand_valid_s=int(
            _pick(
                "heat_demand_valid_s",
                "heat_demand_valid_s",
                "DANFOSS_HEAT_DEMAND_VALID_S",
                DEFAULT_HEAT_DEMAND_VALID_S,
            )
        ),
        armed_rooms=_parse_armed_rooms(
            _pick("armed_rooms", "armed_rooms", "DANFOSS_ARMED_ROOMS", ())
        ),
        allow_runtime_arming=_parse_bool(
            _pick(
                "allow_runtime_arming",
                "allow_runtime_arming",
                "DANFOSS_ALLOW_RUNTIME_ARMING",
                False,
            )
        ),
        default_room_settings=validate_default_room_settings(
            _pick(
                "default_room_settings",
                "default_room_settings",
                "DANFOSS_DEFAULT_ROOM_SETTINGS",
                None,
            )
        ),
        setpoint_timeout_s=float(
            _pick(
                "setpoint_timeout_s",
                "setpoint_timeout_s",
                "DANFOSS_SETPOINT_TIMEOUT_S",
                DEFAULT_SETPOINT_TIMEOUT_S,
            )
        ),
        setpoint_retries=int(
            _pick(
                "setpoint_retries",
                "setpoint_retries",
                "DANFOSS_SETPOINT_RETRIES",
                DEFAULT_SETPOINT_RETRIES,
            )
        ),
        feed_external_sensor=_parse_bool(
            _pick(
                "feed_external_sensor",
                "feed_external_sensor",
                "DANFOSS_FEED_EXTERNAL_SENSOR",
                False,
            )
        ),
        mode_change_keeps_schedule=_parse_bool(
            _pick(
                "mode_change_keeps_schedule",
                "mode_change_keeps_schedule",
                "DANFOSS_MODE_CHANGE_KEEPS_SCHEDULE",
                False,
            )
        ),
        reconcile_drift=_parse_bool(
            _pick("reconcile_drift", "reconcile_drift", "DANFOSS_RECONCILE_DRIFT", False)
        ),
        feed_load_mean=_parse_bool(
            _pick("feed_load_mean", "feed_load_mean", "DANFOSS_FEED_LOAD_MEAN", False)
        ),
        enable_holidays=_parse_bool(
            _pick("enable_holidays", "enable_holidays", "DANFOSS_ENABLE_HOLIDAYS", False)
        ),
        enable_holds=_parse_bool(
            _pick("enable_holds", "enable_holds", "DANFOSS_ENABLE_HOLDS", False)
        ),
        hold_max_duration_s=float(
            _pick(
                "hold_max_duration_s",
                "hold_max_duration_s",
                "DANFOSS_HOLD_MAX_DURATION_S",
                DEFAULT_HOLD_MAX_DURATION_S,
            )
        ),
        propagate_window_open=_parse_bool(
            _pick(
                "propagate_window_open",
                "propagate_window_open",
                "DANFOSS_PROPAGATE_WINDOW_OPEN",
                False,
            )
        ),
        window_open_max_duration_s=float(
            _pick(
                "window_open_max_duration_s",
                "window_open_max_duration_s",
                "DANFOSS_WINDOW_OPEN_MAX_DURATION_S",
                WINDOW_OPEN_MAX_DURATION_S,
            )
        ),
        detect_schedule_loss=_parse_bool(
            _pick(
                "detect_schedule_loss",
                "detect_schedule_loss",
                "DANFOSS_DETECT_SCHEDULE_LOSS",
                False,
            )
        ),
        verify_schedule_writes=_parse_bool(
            _pick(
                "verify_schedule_writes",
                "verify_schedule_writes",
                "DANFOSS_VERIFY_SCHEDULE_WRITES",
                False,
            )
        ),
        schedule_day_writes=_parse_bool(
            _pick(
                "schedule_day_writes",
                "schedule_day_writes",
                "DANFOSS_SCHEDULE_DAY_WRITES",
                False,
            )
        ),
        tick_interval_s=float(
            _pick(
                "tick_interval_s",
                "tick_interval_s",
                "DANFOSS_TICK_INTERVAL_S",
                DEFAULT_TICK_INTERVAL_S,
            )
        ),
        max_writes_per_tick=int(
            _pick("max_writes_per_tick", "max_writes_per_tick", "DANFOSS_MAX_WRITES_PER_TICK", 0)
        ),
        relay_shadow=_parse_bool(
            _pick("relay_shadow", "relay_shadow", "DANFOSS_RELAY_SHADOW", True), default=True
        ),
        relay_shadow_source=str(
            _pick(
                "relay_shadow_source",
                "relay_shadow_source",
                "DANFOSS_RELAY_SHADOW_SOURCE",
                DEFAULT_RELAY_SHADOW_SOURCE,
            )
        ),
        relay_shadow_variants=parse_rules(
            _pick(
                "relay_shadow_variants",
                "relay_shadow_variants",
                "DANFOSS_RELAY_SHADOW_VARIANTS",
                None,
            )
        ),
        relay_shadow_input_stale_s=float(
            _pick(
                "relay_shadow_input_stale_s",
                "relay_shadow_input_stale_s",
                "DANFOSS_RELAY_SHADOW_INPUT_STALE_S",
                DEFAULT_INPUT_STALE_S,
            )
        ),
        relay_shadow_lag_tolerance_s=float(
            _pick(
                "relay_shadow_lag_tolerance_s",
                "relay_shadow_lag_tolerance_s",
                "DANFOSS_RELAY_SHADOW_LAG_TOLERANCE_S",
                DEFAULT_LAG_TOLERANCE_S,
            )
        ),
        relays_z2m=parse_z2m_relays(_pick("relays_z2m", "relays_z2m", "DANFOSS_RELAYS_Z2M", None)),
        relay_z2m_input_stale_s=float(
            _pick(
                "relay_z2m_input_stale_s",
                "relay_z2m_input_stale_s",
                "DANFOSS_RELAY_Z2M_INPUT_STALE_S",
                DEFAULT_Z2M_INPUT_STALE_S,
            )
        ),
        # The drive switch has no CLI flag on purpose: options.json or the environment only.
        relay_drive=_parse_bool(
            _pick("relay_drive", "relay_drive", "DANFOSS_RELAY_DRIVE", False), default=False
        ),
        relay_drive_rule=parse_drive_rule(
            _pick("relay_drive_rule", "relay_drive_rule", "DANFOSS_RELAY_DRIVE_RULE", None)
        ),
        relay_drive_settings=_load_drive_settings(_pick),
    )
    if config.enable_holds and config.tick_interval_s <= 0:
        raise ValueError("enable_holds needs a tick (tick_interval_s): it ends the holds")
    return config


_DRIVE_NUMBER_OPTIONS: tuple[tuple[str, type], ...] = (
    ("fail_delay_s", float),
    ("min_switch_interval_s", float),
    ("max_switches_per_hour", int),
    ("confirm_timeout_s", float),
    ("retries", int),
    ("keepalive_s", float),
)


def _load_drive_settings(pick: Callable[[str, str, str, Any], Any]) -> DriveSettings:
    """``relay_drive_<name>`` options / ``DANFOSS_RELAY_DRIVE_<NAME>`` env vars -> settings."""
    defaults = DriveSettings()
    values: dict[str, Any] = {
        "fail_state": parse_fail_state(
            pick(
                "relay_drive_fail_state",
                "relay_drive_fail_state",
                "DANFOSS_RELAY_DRIVE_FAIL_STATE",
                None,
            )
        )
    }
    for name, kind in _DRIVE_NUMBER_OPTIONS:
        opt = f"relay_drive_{name}"
        raw = pick(opt, opt, f"DANFOSS_{opt.upper()}", getattr(defaults, name))
        values[name] = kind(raw)
    return DriveSettings(**values)


def _parse_armed_rooms(value: Any) -> tuple[str, ...]:
    """Normalize the armed-rooms allowlist from a list (option/CLI) or a comma string (env var)."""
    if value in (None, ""):
        return ()
    items = value if isinstance(value, (list, tuple)) else str(value).split(",")
    return tuple(r.strip() for r in items if str(r).strip())


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="danfoss-room-coordinator",
        description="Standalone room coordinator for Zigbee2MQTT Danfoss heads.",
    )
    parser.add_argument("--options", default=os.environ.get("DANFOSS_OPTIONS_FILE"))
    parser.add_argument("--mqtt-host", default=None)
    parser.add_argument("--mqtt-port", type=int, default=None)
    parser.add_argument("--mqtt-username", default=None)
    parser.add_argument("--mqtt-password", default=None)
    parser.add_argument("--mqtt-tls", action="store_true", default=None)
    parser.add_argument("--source-prefix", dest="source_prefix", default=None)
    parser.add_argument("--base-topic", dest="base_topic", default=None)
    parser.add_argument("--store-path", dest="store_path", default=None)
    parser.add_argument("--heat-demand-valid-s", dest="heat_demand_valid_s", type=int, default=None)
    parser.add_argument(
        "--armed-room",
        dest="armed_rooms",
        action="append",
        default=None,
        metavar="ROOM_ID",
        help="arm a room for head writes (repeatable; closed by default)",
    )
    parser.add_argument(
        "--allow-runtime-arming",
        dest="allow_runtime_arming",
        action="store_true",
        default=None,
        help="accept room/arm and room/disarm requests (closed by default)",
    )
    parser.add_argument(
        "--default-room-settings",
        dest="default_room_settings",
        default=None,
        metavar="JSON",
        help="site template merged at room/create, e.g. '{\"max_setpoint\": 22}'",
    )
    parser.add_argument("--setpoint-timeout-s", dest="setpoint_timeout_s", type=float, default=None)
    parser.add_argument("--setpoint-retries", dest="setpoint_retries", type=int, default=None)
    parser.add_argument(
        "--feed-external-sensor", dest="feed_external_sensor", action="store_true", default=None
    )
    parser.add_argument(
        "--mode-change-keeps-schedule",
        dest="mode_change_keeps_schedule",
        action="store_true",
        default=None,
    )
    parser.add_argument(
        "--reconcile-drift", dest="reconcile_drift", action="store_true", default=None
    )
    parser.add_argument(
        "--feed-load-mean", dest="feed_load_mean", action="store_true", default=None
    )
    parser.add_argument(
        "--enable-holidays", dest="enable_holidays", action="store_true", default=None
    )
    parser.add_argument(
        "--enable-holds",
        dest="enable_holds",
        action="store_true",
        default=None,
        help="accept room/hold requests (closed by default, see docs/room-hold.md)",
    )
    parser.add_argument(
        "--hold-max-duration-s", dest="hold_max_duration_s", type=float, default=None
    )
    parser.add_argument(
        "--propagate-window-open", dest="propagate_window_open", action="store_true", default=None
    )
    parser.add_argument(
        "--detect-schedule-loss", dest="detect_schedule_loss", action="store_true", default=None
    )
    parser.add_argument(
        "--verify-schedule-writes", dest="verify_schedule_writes", action="store_true", default=None
    )
    parser.add_argument(
        "--schedule-day-writes", dest="schedule_day_writes", action="store_true", default=None
    )
    parser.add_argument(
        "--window-open-max-duration-s",
        dest="window_open_max_duration_s",
        type=float,
        default=None,
    )
    parser.add_argument("--tick-interval-s", dest="tick_interval_s", type=float, default=None)
    parser.add_argument("--max-writes-per-tick", dest="max_writes_per_tick", type=int, default=None)
    parser.add_argument(
        "--no-relay-shadow",
        dest="relay_shadow",
        action="store_false",
        default=None,
        help="turn off the boiler relay shadow mode (read only, on by default)",
    )
    parser.add_argument("--relay-shadow-source", dest="relay_shadow_source", default=None)
    parser.add_argument(
        "--relay-shadow-input-stale-s", dest="relay_shadow_input_stale_s", type=float, default=None
    )
    parser.add_argument(
        "--relay-shadow-lag-tolerance-s",
        dest="relay_shadow_lag_tolerance_s",
        type=float,
        default=None,
    )
    parser.add_argument("--dry-run", action="store_true")
    return parser


def run_coordinator(
    config: CoordinatorConfig,
    *,
    transport: MqttTransport | None = None,
    stop_event: threading.Event | None = None,
) -> None:
    """Connect, run the coordinator, and block until ``stop_event`` is set (or SIGINT/SIGTERM)."""
    own_transport = transport is None
    if transport is None:
        paho = _ReconnectCountingTransport(
            host=config.mqtt_host,
            port=config.mqtt_port,
            base_topic=config.base_topic,
            username=config.mqtt_username,
            password=config.mqtt_password,
            tls=config.mqtt_tls,
            client_id="danfoss-room-coordinator",
        )
        paho.connect()
        transport = paho

    store = RoomStore(config.store_path).load()
    coordinator = RoomCoordinator(
        transport,
        store,
        source_prefix=config.source_prefix,
        base_topic=config.base_topic,
        heat_demand_valid_s=config.heat_demand_valid_s,
        armed_rooms=config.armed_rooms,
        allow_runtime_arming=config.allow_runtime_arming,
        default_room_settings=config.default_room_settings,
        setpoint_timeout_s=config.setpoint_timeout_s,
        setpoint_retries=config.setpoint_retries,
        feed_external_sensor=config.feed_external_sensor,
        mode_change_keeps_schedule=config.mode_change_keeps_schedule,
        reconcile_drift=config.reconcile_drift,
        feed_load_mean=config.feed_load_mean,
        enable_holidays=config.enable_holidays,
        enable_holds=config.enable_holds,
        hold_max_duration_s=config.hold_max_duration_s,
        propagate_window_open=config.propagate_window_open,
        window_open_max_duration_s=config.window_open_max_duration_s,
        detect_schedule_loss=config.detect_schedule_loss,
        verify_schedule_writes=config.verify_schedule_writes,
        schedule_day_writes=config.schedule_day_writes,
        tick_interval_s=config.tick_interval_s,
        max_writes_per_tick=config.max_writes_per_tick,
        relay_shadow=config.relay_shadow,
        relay_shadow_source=config.relay_shadow_source,
        relay_shadow_rules=config.relay_shadow_variants,
        relay_shadow_input_stale_s=config.relay_shadow_input_stale_s,
        relay_shadow_lag_tolerance_s=config.relay_shadow_lag_tolerance_s,
        relays_z2m=config.relays_z2m,
        relay_z2m_input_stale_s=config.relay_z2m_input_stale_s,
        relay_drive=config.relay_drive,
        relay_drive_rule=config.relay_drive_rule,
        relay_drive_settings=config.relay_drive_settings,
    )
    coordinator.start()

    stop = stop_event or threading.Event()
    try:
        stop.wait()
    finally:
        coordinator.stop()
        if own_transport and isinstance(transport, PahoMqttTransport):
            transport.disconnect()


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for ``danfoss-room-coordinator``."""
    logging.basicConfig(level=logging.INFO)
    args = build_arg_parser().parse_args(argv)
    try:
        config = load_coordinator_config(args)
    except ValueError as err:
        _LOGGER.error("room coordinator: invalid configuration: %s", err)
        return 2
    _LOGGER.info(
        "room coordinator: source %s -> base %s on %s:%d (store %s)",
        config.source_prefix,
        config.base_topic,
        config.mqtt_host,
        config.mqtt_port,
        config.store_path,
    )
    if config.armed_rooms:
        _LOGGER.warning(
            "writes ARMED for room(s) %s "
            "(sensor=%s, reconcile=%s, load=%s, holidays=%s, window=%s)",
            ", ".join(config.armed_rooms),
            config.feed_external_sensor,
            config.reconcile_drift,
            config.feed_load_mean,
            config.enable_holidays,
            config.propagate_window_open,
        )
    elif not config.allow_runtime_arming:
        _LOGGER.info("all head writes closed (no armed rooms): read-only, Stage 1 behaviour")
    if config.allow_runtime_arming:
        _LOGGER.warning(
            "runtime arming allowed: room/arm and room/disarm requests are accepted "
            "(rooms armed at run time are persisted in %s)",
            config.store_path,
        )
    if config.relay_shadow:
        _LOGGER.info(
            "boiler relay shadow mode on (reads %s, publishes %s/bridge/relay_shadow, "
            "never writes a relay)",
            config.relay_shadow_source,
            config.base_topic,
        )
    for relay in config.relays_z2m:
        armed = config.relay_drive and relay.drive
        log = _LOGGER.warning if armed else _LOGGER.info
        log(
            "boiler relay %s on %s (rooms %s): %s",
            relay.device,
            config.source_prefix,
            ", ".join(relay.rooms),
            "drive ARMED, the coordinator commands it"
            if armed
            else "read only (shadow), never commanded",
        )
    if args.dry_run:
        return 0

    stop_event = threading.Event()

    def _request_stop(*_a: Any) -> None:
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(ValueError, OSError):
            signal.signal(sig, _request_stop)

    run_coordinator(config, stop_event=stop_event)
    return 0
