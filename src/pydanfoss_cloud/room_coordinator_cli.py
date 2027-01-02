"""CLI and configuration loader for the standalone room coordinator daemon."""

from __future__ import annotations

import argparse
import contextlib
import json
import logging
import os
import signal
import threading
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from . import room_coordinator as _rc
from .mqtt_transport import MqttTransport, PahoMqttTransport
from .relay_drive import DriveSettings, parse_fail_state
from .relay_shadow import (
    DEFAULT_INPUT_STALE_S,
    DEFAULT_LAG_TOLERANCE_S,
    DEFAULT_RELAY_SHADOW_SOURCE,
    DEFAULT_RULES,
    RelayRule,
    parse_rules,
)
from .relay_z2m import (
    DEFAULT_DRIVE_RULE,
    DEFAULT_Z2M_INPUT_STALE_S,
    DRIVE_RULE_NAME,
    Z2mRelayConfig,
    parse_z2m_relays,
)
from .room_control import WINDOW_OPEN_MAX_DURATION_S
from .room_coordinator import (
    DEFAULT_BASE_TOPIC,
    DEFAULT_HOLD_MAX_DURATION_S,
    DEFAULT_SETPOINT_RETRIES,
    DEFAULT_SETPOINT_TIMEOUT_S,
    DEFAULT_SOURCE_PREFIX,
    DEFAULT_TICK_INTERVAL_S,
    validate_default_room_settings,
)
from .room_store import RoomStore
from .room_view import DEFAULT_HEAT_DEMAND_VALID_S

_LOGGER = logging.getLogger(__name__)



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
        paho = _rc._ReconnectCountingTransport(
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
    coordinator = _rc.RoomCoordinator(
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
