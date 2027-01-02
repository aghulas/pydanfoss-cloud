"""Boiler relay **on Zigbee2MQTT**: the read side (shadow source ``zigbee2mqtt``).

Once a boiler relay (Danfoss ``014G2479``) leaves its Danfoss gateway for Zigbee2MQTT, nothing
publishes ``bridge/relays`` or ``danfoss.room_id`` for it any more, and Zigbee2MQTT has **no
definition** for it (relay design, ``ha-danfoss-ally`` ``docs/archive/relay-zigbee.md`` §2.2). This
module reads such a relay all the same, **read only**:

- the relay is identified by **configuration** (its Zigbee2MQTT friendly name or IEEE address),
  never by classification: whatever definition Zigbee2MQTT generates for it (vendor, model) is
  ignored;
- its state is parsed **tolerantly** (``parse_relay_state``): ``state`` (``ON`` / ``OFF``, any
  case, or a boolean), or exactly one ``state_<endpoint>`` key, or ``relay_on``; anything else is
  unknown, never guessed;
- its linked rooms are **coordinator rooms** (``room_id`` of the store), listed in the
  configuration; a room's heads are the store's members, read on the same Zigbee2MQTT prefix;
- freshness follows Zigbee2MQTT, not ``danfoss2mqtt``: a generic on/off device reports its state
  on change at best, so the relay's last reported state does not age. It becomes unknown when the
  relay goes ``offline`` in Zigbee2MQTT's availability (if enabled there), or after a broker
  reconnection that may have hidden a change. The ``014G2479`` refuses to configure even the report
  on change: its last known state may be out of date until it is read again
  (``docs/relay-zigbee2mqtt.md``). A head's ``heat_required`` ages after ``input_stale_s`` (2 h by
  default, design §4.3).

The decision and the statistics are those of :class:`~pydanfoss_cloud.relay_shadow.RelayShadow`
(same rules, same payload per relay, ``resolved_by: "store"``). Like it, this module has no
transport and no write function. The write side is :mod:`pydanfoss_cloud.relay_drive`, closed by
default, and the only code that publishes a relay command is the coordinator's
``_publish_relay_command``.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from .decode import DanfossDevice
from .relay_shadow import (
    BASELINE_RULE,
    DEFAULT_LAG_TOLERANCE_S,
    DEFAULT_MAX_GAP_S,
    DEFAULT_RULES,
    DEFAULT_SHADOW_VALID_S,
    RESOLVED_BY_STORE,
    UNKNOWN_RELAY_OFFLINE,
    UNKNOWN_RELAY_STATE,
    RelayRule,
    RelayShadow,
    _Device,
)
from .room_store import normalize_address
from .z2m_contract import decode_z2m_descriptor, decode_z2m_state

DEFAULT_Z2M_SOURCE = "zigbee2mqtt"
# Heads on Zigbee2MQTT: ``heat_required`` is reported within 60 s of a change and at least every
# 12 h; Zigbee2MQTT repeats the cached value in every state message of the head (``cache_state``,
# on by default). Design §4.3: 2 h.
DEFAULT_Z2M_INPUT_STALE_S = 7200.0
DEFAULT_STATE_KEY = "state"
# The rule the drive stage follows (design §4.3 starting values). Its name is reserved.
DRIVE_RULE_NAME = "drive"
DEFAULT_DRIVE_RULE = RelayRule(
    DRIVE_RULE_NAME,
    min_rooms_calling=1,
    on_delay_s=120,
    off_delay_s=900,
    min_on_s=600,
    min_off_s=300,
)

_ON_TEXT = frozenset({"on", "true", "1"})
_OFF_TEXT = frozenset({"off", "false", "0"})


# --- configuration -------------------------------------------------------------------------------


@dataclass(frozen=True)
class Z2mRelayConfig:
    """One boiler relay read on Zigbee2MQTT.

    ``device`` is its Zigbee2MQTT friendly name or IEEE address; ``rooms`` the coordinator room
    ids whose heads drive it; ``state_key`` the property holding its on/off state (``state`` for a
    generated on/off definition); ``drive`` the per-relay allow-list of the drive stage (the global
    ``relay_drive`` switch must also be on).
    """

    device: str
    rooms: tuple[str, ...]
    state_key: str = DEFAULT_STATE_KEY
    drive: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {
            "device": self.device,
            "rooms": list(self.rooms),
            "state_key": self.state_key,
            "drive": self.drive,
        }


def parse_z2m_relays(raw: Any) -> tuple[Z2mRelayConfig, ...]:
    """Validate the ``relays_z2m`` option (a list, or its JSON text from an env var).

    Each item: ``{"device": "<friendly name or IEEE>", "rooms": ["<room_id>", ...],
    "state_key": "state", "drive": false}``. Empty gives no relay. Raises ``ValueError``.
    """
    if raw in (None, "", [], ()):
        return ()
    if isinstance(raw, str):
        raw = json.loads(raw)
    if not isinstance(raw, list | tuple):
        raise ValueError("relays_z2m must be a list")
    out: list[Z2mRelayConfig] = []
    seen: set[str] = set()
    for item in raw:
        if not isinstance(item, Mapping):
            raise ValueError("each relays_z2m item must be an object")
        device = str(item.get("device") or "").strip()
        if not device or "/" in device or "#" in device or "+" in device:
            raise ValueError(f"relays_z2m: invalid device {device!r}")
        key = normalize_address(device)
        if key in seen:
            raise ValueError(f"relays_z2m: device {device!r} listed twice")
        seen.add(key)
        rooms_raw = item.get("rooms")
        if isinstance(rooms_raw, str):
            rooms_raw = [r for r in rooms_raw.split(",")]
        if not isinstance(rooms_raw, list | tuple) or not rooms_raw:
            raise ValueError(f"relays_z2m {device}: rooms must be a non-empty list of room ids")
        rooms = tuple(dict.fromkeys(str(r).strip() for r in rooms_raw if str(r).strip()))
        if not rooms:
            raise ValueError(f"relays_z2m {device}: rooms must be a non-empty list of room ids")
        state_key = str(item.get("state_key") or DEFAULT_STATE_KEY).strip()
        if not (state_key == "state" or state_key.startswith("state_") or state_key == "relay_on"):
            raise ValueError(
                f"relays_z2m {device}: state_key must be state, state_<ep> or relay_on"
            )
        drive = item.get("drive", False)
        if not isinstance(drive, bool):
            raise ValueError(f"relays_z2m {device}: drive must be true or false")
        out.append(Z2mRelayConfig(device=device, rooms=rooms, state_key=state_key, drive=drive))
    return tuple(out)


# --- tolerant state parsing ----------------------------------------------------------------------


def _on_off(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        text = value.strip().lower()
        if text in _ON_TEXT:
            return True
        if text in _OFF_TEXT:
            return False
    return None


def parse_relay_state(
    payload: Mapping[str, Any], state_key: str = DEFAULT_STATE_KEY
) -> tuple[bool | None, str | None]:
    """The relay's on/off state from a Zigbee2MQTT state message, and the key it was read from.

    The configured key first. With the default ``state`` key absent, exactly one ``state_<ep>``
    key (a multi-endpoint generated definition) is accepted; two or more are ambiguous. Then
    ``relay_on`` (the ``danfoss2mqtt`` dialect). ``TOGGLE``, numbers and anything else give
    ``(None, None)``: never guessed.
    """
    if state_key in payload:
        value = _on_off(payload[state_key])
        return (value, state_key) if value is not None else (None, None)
    if state_key == DEFAULT_STATE_KEY:
        endpoints = [k for k in payload if isinstance(k, str) and k.startswith("state_")]
        endpoints = [k for k in endpoints if _on_off(payload[k]) is not None]
        if len(endpoints) == 1:
            return _on_off(payload[endpoints[0]]), endpoints[0]
        if len(endpoints) > 1:
            return None, None
    if isinstance(payload.get("relay_on"), bool):
        return payload["relay_on"], "relay_on"
    return None, None


# --- tracker -------------------------------------------------------------------------------------


@dataclass(frozen=True)
class StoreRoom:
    """What the tracker needs of a coordinator room (a snapshot, taken at each evaluation)."""

    room_id: str
    name: str
    members: tuple[str, ...]


@dataclass(frozen=True)
class RelayInput:
    """The relay as last read, for the drive stage."""

    present: bool  # listed in Zigbee2MQTT's bridge/devices
    friendly: str | None  # its current friendly name (the topic of a command)
    reported: bool | None  # last reported state; None = unknown
    available: bool | None  # Zigbee2MQTT availability; None = not published
    seen_at: float | None  # monotonic time of the last state message that carried a state
    state_key: str  # the key the state was read from (or the configured one)


class Z2mRelayShadow(RelayShadow):
    """Read-only shadow of boiler relays paired to Zigbee2MQTT (one prefix, configured relays).

    ``ingest`` takes the Zigbee2MQTT messages (topic suffix after the prefix), ``evaluate`` the
    current coordinator rooms. Each relay is keyed by its configured ``device`` string.
    """

    def __init__(
        self,
        relays: Sequence[Z2mRelayConfig],
        *,
        source: str = DEFAULT_Z2M_SOURCE,
        rules: Sequence[RelayRule] = DEFAULT_RULES,
        drive_rule: RelayRule = DEFAULT_DRIVE_RULE,
        input_stale_s: float = DEFAULT_Z2M_INPUT_STALE_S,
        lag_tolerance_s: float = DEFAULT_LAG_TOLERANCE_S,
        max_gap_s: float = DEFAULT_MAX_GAP_S,
        valid_for_s: int = DEFAULT_SHADOW_VALID_S,
    ) -> None:
        drive = RelayRule(
            DRIVE_RULE_NAME,
            min_rooms_calling=drive_rule.min_rooms_calling,
            on_delay_s=drive_rule.on_delay_s,
            off_delay_s=drive_rule.off_delay_s,
            min_on_s=drive_rule.min_on_s,
            min_off_s=drive_rule.min_off_s,
        )
        others = [r for r in rules if r.name not in (BASELINE_RULE.name, DRIVE_RULE_NAME)]
        super().__init__(
            source=source,
            rules=(BASELINE_RULE, *others, drive),
            input_stale_s=input_stale_s,
            lag_tolerance_s=lag_tolerance_s,
            max_gap_s=max_gap_s,
            valid_for_s=valid_for_s,
        )
        self._configs: dict[str, Z2mRelayConfig] = {c.device: c for c in relays}
        self._store_rooms: dict[str, StoreRoom] = {}
        self._state_keys: dict[str, str] = {}  # relay device -> key its state was last read from
        # Last state / availability of names ``bridge/devices`` has not listed (yet), with their
        # reception time: retained messages come in no guaranteed order at subscription.
        self._early_states: dict[str, tuple[str, float]] = {}
        self._early_availability: dict[str, tuple[str, float]] = {}

    @property
    def relays(self) -> tuple[Z2mRelayConfig, ...]:
        return tuple(self._configs.values())

    # --- ingestion ------------------------------------------------------------------------------

    def _config_for_entry(self, entry: Mapping[str, Any]) -> Z2mRelayConfig | None:
        friendly = str(entry.get("friendly_name") or "")
        ieee = str(entry.get("ieee_address") or "")
        for cfg in self._configs.values():
            if cfg.device == friendly or (
                ieee and normalize_address(cfg.device) == normalize_address(ieee)
            ):
                return cfg
        return None

    def _ingest_devices(self, text: str) -> None:
        try:
            entries = json.loads(text)
        except ValueError:
            return
        if not isinstance(entries, list):
            return
        devices: dict[str, _Device] = {}
        by_friendly: dict[str, str] = {}
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            friendly = str(entry.get("friendly_name") or entry.get("ieee_address") or "")
            ieee = str(entry.get("ieee_address") or "")
            cfg = self._config_for_entry(entry)
            dev: DanfossDevice | None
            if cfg is not None:
                # Identified by configuration only: the generated definition is not trusted.
                dev = DanfossDevice(
                    id=ieee or friendly,
                    name=friendly,
                    category="relay",
                    node_id=ieee.removeprefix("0x") or None,
                    online=not bool(entry.get("disabled", False)),
                )
            else:
                dev = decode_z2m_descriptor(entry)
                if dev is None or not dev.is_head or dev.read_only:
                    continue
            key = normalize_address(dev.id)
            old = self._devices.get(key)
            if old is not None and old.dev.category == dev.category:
                item = old
                item.dev.name = dev.name
                item.dev.online = dev.online if cfg is not None else item.dev.online
            else:
                item = _Device(dev=dev)
            devices[key] = item
            by_friendly[friendly] = key
        self._devices = devices
        self._by_friendly = by_friendly
        self._apply_early_messages()

    def _apply_early_messages(self) -> None:
        """Apply what came before the device list, then drop it (names not listed included)."""
        states, self._early_states = self._early_states, {}
        availability, self._early_availability = self._early_availability, {}
        for friendly, (text, seen_at) in states.items():
            if friendly in self._by_friendly:
                self._ingest_state(friendly, text, seen_at)
        for friendly, (text, seen_at) in availability.items():
            if friendly in self._by_friendly:
                self._ingest_availability(friendly, text, seen_at)

    def _ingest_availability(self, friendly: str, text: str, now: float) -> None:
        if self._entry(friendly) is None:
            self._early_availability[friendly] = (text, now)
            return
        super()._ingest_availability(friendly, text, now)

    def _ingest_state(self, friendly: str, text: str, now: float) -> None:
        entry = self._entry(friendly)
        if entry is None:
            self._early_states[friendly] = (text, now)
            return
        try:
            payload = json.loads(text)
        except ValueError:
            return
        if not isinstance(payload, dict):
            return
        if entry.dev.is_relay:
            cfg = self._config_for_key(normalize_address(entry.dev.id))
            if cfg is None:
                return
            value, key = parse_relay_state(payload, cfg.state_key)
            if value is None or key is None:
                return  # no usable state in this message: nothing learned, nothing refreshed
            entry.dev.relay_on = value
            entry.seen_at = now
            self._state_keys[cfg.device] = key
            return
        decode_z2m_state(entry.dev, payload, now=now)
        if payload.get("heat_required") is not None:
            entry.seen_at = now

    def _config_for_key(self, key: str) -> Z2mRelayConfig | None:
        for cfg in self._configs.values():
            dev = self._relay_device(cfg.device)
            if dev is not None and normalize_address(dev.dev.id) == key:
                return cfg
        return None

    def invalidate_inputs(self, before: float | None = None) -> None:
        """Forget what may have changed unseen (after a broker reconnection).

        Messages published while the coordinator was disconnected are lost (Zigbee2MQTT does not
        retain device states by default). Every reading older than ``before`` (monotonic; all of
        them when None) becomes unknown until its next message, the relay's state included. A
        reading received since ``before`` (a retained message redelivered on reconnection) is
        kept. The decision is then unknown, never "no demand".
        """
        with self._lock:
            for early in (self._early_states, self._early_availability):
                for name in [n for n, (_t, at) in early.items() if before is None or at < before]:
                    del early[name]
            for item in self._devices.values():
                if before is not None and item.seen_at is not None and item.seen_at >= before:
                    continue
                item.seen_at = None
                if item.dev.is_relay:
                    item.dev.relay_on = None
                else:
                    item.dev.heat_request = None
                    item.dev.adaptation_only = False
                    item.dev.adaptation_seen_at = None

    # --- resolution -----------------------------------------------------------------------------

    def _relay_ids(self) -> set[str]:
        return set(self._configs)

    def _relay_device(self, relay_id: str) -> _Device | None:
        cfg = self._configs.get(relay_id)
        if cfg is None:
            return None
        key = self._by_friendly.get(cfg.device)
        if key is not None:
            return self._devices.get(key)
        item = self._devices.get(normalize_address(cfg.device))
        return item if item is not None and item.dev.is_relay else None

    def _heads_of_room(
        self, room_id: str, name: Any, relay_home: str | None
    ) -> tuple[list[_Device] | None, str | None]:
        """Heads of one coordinator room: its store members, as Zigbee2MQTT lists them.

        A room missing from the store is unknown. A member that Zigbee2MQTT does not list (yet)
        counts as an unknown head, so the room can never be read as idle without it.
        """
        room = self._store_rooms.get(room_id)
        if room is None:
            return None, None
        heads: list[_Device] = []
        for member in room.members:
            item = self._devices.get(normalize_address(member))
            if item is None or not item.dev.is_head:
                # Placeholder: online, never reported, so its vote is "unknown".
                item = _Device(
                    dev=DanfossDevice(id=member, name=member, category="head", online=True)
                )
            heads.append(item)
        return heads, RESOLVED_BY_STORE

    def _relay_real(self, relay: _Device | None, now: float) -> tuple[bool | None, str | None]:
        """The relay's reported state. It does not age (a generic on/off device reports on change
        at best); it is unknown when never reported, and offline per Zigbee2MQTT's availability."""
        if relay is None or relay.dev.relay_on is None:
            return None, UNKNOWN_RELAY_STATE
        if relay.available is False or not relay.dev.online:
            return None, UNKNOWN_RELAY_OFFLINE
        return relay.dev.relay_on, None

    # --- evaluation -----------------------------------------------------------------------------

    def evaluate_rooms(
        self, rooms: Iterable[StoreRoom], now: float, wall_ts: float
    ) -> dict[str, Any]:
        """``evaluate`` with the current coordinator rooms (each relay's links are its config)."""
        snapshot = {r.room_id: r for r in rooms}
        with self._lock:
            self._store_rooms = snapshot
            self._relay_rooms = {
                cfg.device: [
                    {
                        "room_id": rid,
                        "name": snapshot[rid].name if rid in snapshot else None,
                        "linked": True,
                    }
                    for rid in cfg.rooms
                ]
                for cfg in self._configs.values()
            }
        payload = self.evaluate(now, wall_ts)
        payload["relays_config"] = {c.device: c.as_dict() for c in self._configs.values()}
        return payload

    def relay_input(self, relay_id: str) -> RelayInput:
        """The relay as last read (for the drive stage)."""
        cfg = self._configs[relay_id]
        with self._lock:
            item = self._relay_device(relay_id)
            if item is None:
                return RelayInput(False, None, None, None, None, cfg.state_key)
            reported = item.dev.relay_on
            if item.available is False or not item.dev.online:
                reported = None
            return RelayInput(
                present=True,
                friendly=item.dev.name,
                reported=reported,
                available=item.available,
                seen_at=item.seen_at,
                state_key=self._state_keys.get(cfg.device, cfg.state_key),
            )

    @property
    def source_online(self) -> bool | None:
        return self._source_online
