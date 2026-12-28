"""Boiler relay **shadow mode** for the room coordinator (stage B of the relay design).

For each boiler relay that ``danfoss2mqtt`` publishes, compute the ON/OFF decision the coordinator
*would* take from the heat demand of the relay's **linked** rooms, compare it continuously with the
relay state the cloud reports, and account, over the observation window, how often the baseline
rule agrees with the cloud and how much ON time each variant rule would have saved.

**Strictly read only.** This module has no transport, no client and no write function: it parses
messages handed to it and returns a JSON-ready dict. The coordinator publishes that dict on its own
``<base>/bridge/relay_shadow`` topic and nothing else. No relay command, no ``/set``, no request
topic. Payload contract: ``docs/relay-shadow.md``.

Decision rule (``relay_demand``), three-valued and never guessed:

- a head *calls* when it is online, its reading is fresh and ``heat_required`` (DP 162) is True,
  unless that demand is proven to come from its adaptation run alone
  (``z2m_contract.is_adaptation_only``: it is then idle), or to be what is left of it just after
  its end (``z2m_contract.ADAPTATION_TAIL_S``); it is *idle* when online, fresh and False; an
  offline head does not vote; anything else (stale, never reported) is *unknown*;
- a linked room calls when one of its heads calls; it is idle when every voting head is idle;
  otherwise (no voting head, a head unknown, the room not resolved to heads) it is unknown;
- the relay is wanted ON when at least ``min_rooms_calling`` rooms call, OFF when even every
  unknown room calling would not reach that number, and unknown otherwise.

The baseline (``min_rooms_calling = 1``, no delay) is the rule observed on the real cloud relays
(on as soon as one head of the linked rooms asks for heat), minus the adaptation runs. Variants
add a room threshold and on/off delays and minimum hold times (``step_decision``).
"""

from __future__ import annotations

import json
import threading
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any

from .decode import DanfossDevice
from .room_store import normalize_address
from .z2m_contract import decode_z2m_descriptor, decode_z2m_state

DEFAULT_RELAY_SHADOW_SOURCE = "danfoss2mqtt"
# A head or relay reading older than this is unknown. ``danfoss2mqtt`` republishes every device,
# retained, on every poll (60 s by default), so 15 min is several missed polls.
DEFAULT_INPUT_STALE_S = 900.0
# A disagreement shorter than this is counted as "lag" (the bridge reads heads and relay on its
# poll, and the cloud switches the relay a little after the heads), not as a real disagreement.
DEFAULT_LAG_TOLERANCE_S = 300.0
# The retained topic is republished at least this often (and at once when a decision changes).
DEFAULT_PUBLISH_INTERVAL_S = 60.0
# Validity of the published message: a reader treats an older message as unknown.
DEFAULT_SHADOW_VALID_S = 900
# Longest interval between two evaluations counted in the statistics; the rest is a "gap".
DEFAULT_MAX_GAP_S = 300.0
# How many long disagreement episodes are kept per relay (most recent).
MAX_EPISODES_KEPT = 10

UNKNOWN_SOURCE_OFFLINE = "source_offline"
UNKNOWN_LINKS = "links_unknown"
UNKNOWN_RELAY_STATE = "relay_state_unknown"
UNKNOWN_RELAY_OFFLINE = "relay_offline"
UNKNOWN_RELAY_STALE = "relay_stale"
UNKNOWN_DEMAND = "demand_unknown"
UNKNOWN_GAP = "gap"

RESOLVED_BY_ROOM_ID = "room_id"
RESOLVED_BY_NAME = "name"
# Zigbee2MQTT relays (``relay_z2m``): the room's heads are the coordinator store's members.
RESOLVED_BY_STORE = "store"


# --- rules ---------------------------------------------------------------------------------------


@dataclass(frozen=True)
class RelayRule:
    """One decision rule evaluated in the shadow: a room threshold plus hysteresis (seconds)."""

    name: str
    min_rooms_calling: int = 1
    on_delay_s: float = 0.0
    off_delay_s: float = 0.0
    min_on_s: float = 0.0
    min_off_s: float = 0.0

    def as_dict(self) -> dict[str, Any]:
        return {
            "min_rooms_calling": self.min_rooms_calling,
            "on_delay_s": self.on_delay_s,
            "off_delay_s": self.off_delay_s,
            "min_on_s": self.min_on_s,
            "min_off_s": self.min_off_s,
        }


BASELINE_RULE = RelayRule("baseline")

# Default variants: the baseline (observed cloud rule), "more than one room", and the starting
# hysteresis values of the relay design (§4.3).
DEFAULT_RULES: tuple[RelayRule, ...] = (
    BASELINE_RULE,
    RelayRule("min_rooms_2", min_rooms_calling=2),
    RelayRule("hysteresis", on_delay_s=120, off_delay_s=900, min_on_s=600, min_off_s=300),
)

_RULE_NUMBER_KEYS = ("on_delay_s", "off_delay_s", "min_on_s", "min_off_s")


def parse_rules(raw: Any) -> tuple[RelayRule, ...]:
    """Validate a variant list (options.json list, or its JSON text from an env var).

    Each item: ``{"name": str, "min_rooms_calling": int >= 1, "on_delay_s": s, ...}``. The
    baseline is always evaluated first (it is the rule compared with the cloud) and cannot be
    redefined. ``None`` or an empty value gives ``DEFAULT_RULES``. Raises ``ValueError``.
    """
    if raw in (None, "", [], ()):
        return DEFAULT_RULES
    if isinstance(raw, str):
        raw = json.loads(raw)
    if not isinstance(raw, list | tuple):
        raise ValueError("relay_shadow_variants must be a list")
    rules: list[RelayRule] = [BASELINE_RULE]
    for item in raw:
        if not isinstance(item, Mapping):
            raise ValueError("each relay shadow variant must be an object")
        name = str(item.get("name") or "").strip()
        if not name or name in {r.name for r in rules}:
            raise ValueError(f"relay shadow variant needs a unique name, got {name!r}")
        k = item.get("min_rooms_calling", 1)
        if isinstance(k, bool) or not isinstance(k, int) or k < 1:
            raise ValueError(f"variant {name}: min_rooms_calling must be an integer >= 1")
        numbers: dict[str, float] = {}
        for key in _RULE_NUMBER_KEYS:
            val = item.get(key, 0)
            if isinstance(val, bool) or not isinstance(val, int | float) or val < 0:
                raise ValueError(f"variant {name}: {key} must be a number >= 0")
            numbers[key] = float(val)
        rules.append(RelayRule(name=name, min_rooms_calling=k, **numbers))
    return tuple(rules)


# --- pure decision functions ---------------------------------------------------------------------


def head_vote(
    *,
    online: bool,
    heat_required: bool | None,
    age_s: float | None,
    stale_s: float,
    adaptation_only: bool = False,
) -> bool | None | str:
    """One head's vote: True (calls), False (idle), ``"offline"`` (no vote), None (unknown).

    ``adaptation_only`` turns a call into idle, never into unknown: an unknown demand would end in
    the drive stage's fail state (ON). An offline or stale head is unaffected by it.
    """
    if not online:
        return "offline"
    if heat_required is None or age_s is None or age_s > stale_s:
        return None
    return bool(heat_required) and not adaptation_only


def room_demand(votes: Iterable[bool | None | str]) -> bool | None:
    """A room's demand from its heads' votes (``head_vote``): True, False or None (unknown)."""
    voting = [v for v in votes if v != "offline"]
    if any(v is True for v in voting):
        return True
    if not voting or any(v is None for v in voting):
        return None
    return False


def relay_demand(rooms: Sequence[bool | None], min_rooms_calling: int = 1) -> bool | None:
    """Three-valued relay demand from the linked rooms' demand (None = unknown room).

    ON once ``min_rooms_calling`` rooms are known to call; OFF when even all unknown rooms calling
    would stay below it; unknown in between. With no linked room the relay is never wanted.
    """
    calling = sum(1 for r in rooms if r is True)
    unknown = sum(1 for r in rooms if r is None)
    if calling >= min_rooms_calling:
        return True
    if calling + unknown < min_rooms_calling:
        return False
    return None


@dataclass(frozen=True)
class DeciderState:
    """State of one rule's decision for one relay (``step_decision``)."""

    output: bool | None = None
    since: float = 0.0
    pending: bool | None = None
    pending_since: float = 0.0
    switches: int = 0


def step_decision(
    state: DeciderState, demand: bool | None, now: float, rule: RelayRule
) -> DeciderState:
    """Advance one rule's decision with the current relay demand (pure).

    The first known demand is adopted at once. A change of demand is followed only once it has
    lasted ``on_delay_s`` / ``off_delay_s`` **and** the current output has been held
    ``min_on_s`` / ``min_off_s``. An unknown demand freezes the decision (no switch, pending change
    dropped); the caller reports that sample as unknown.
    """
    if demand is None:
        return replace(state, pending=None)
    if state.output is None:
        return DeciderState(output=demand, since=now)
    if demand == state.output:
        return replace(state, pending=None)
    pending_since = state.pending_since if state.pending == demand else now
    delay = rule.on_delay_s if demand else rule.off_delay_s
    hold = rule.min_on_s if state.output else rule.min_off_s
    if now - pending_since >= delay and now - state.since >= hold:
        return DeciderState(output=demand, since=now, switches=state.switches + 1)
    return replace(state, pending=demand, pending_since=pending_since)


# --- statistics ----------------------------------------------------------------------------------


def _ratio(num: float, den: float) -> float | None:
    return round(num / den, 4) if den > 0 else None


@dataclass
class _VariantStats:
    known_s: float = 0.0
    on_s: float = 0.0
    real_on_s: float = 0.0

    def as_dict(self, switches: int) -> dict[str, Any]:
        saved = self.real_on_s - self.on_s
        return {
            "known_s": round(self.known_s),
            "on_s": round(self.on_s),
            "real_on_s": round(self.real_on_s),
            "saved_on_s": round(saved),
            "saved_ratio": _ratio(saved, self.real_on_s),
            "switches": switches,
        }


@dataclass
class _RelayStats:
    observed_s: float = 0.0
    agree_s: float = 0.0
    disagree_s: float = 0.0
    tolerated_s: float = 0.0
    unknown_s: dict[str, float] = field(default_factory=dict)
    real_on_s: float = 0.0
    real_switches: int = 0
    episodes: int = 0
    long_episodes: int = 0
    last_episodes: list[dict[str, Any]] = field(default_factory=list)
    # Ongoing disagreement episode: (start monotonic, start wall ts, baseline, real, rooms).
    open_episode: tuple[float, float, bool, bool, list[str]] | None = None
    variants: dict[str, _VariantStats] = field(default_factory=dict)


@dataclass
class _Sample:
    """What was true for one relay at the last evaluation (attributed to the following interval)."""

    real: bool | None
    outputs: dict[str, bool | None]
    reason: str | None


# --- tracker -------------------------------------------------------------------------------------


@dataclass
class _Device:
    dev: DanfossDevice
    seen_at: float | None = None  # monotonic time of the last state message
    available: bool | None = None  # from ``<name>/availability``
    room_id: str | None = None  # Tuya room id from ``danfoss.room_id`` (bridge/devices)
    home_id: str | None = None


def norm_name(name: Any) -> str:
    """Room name key, as the Companion matches rooms: case-folded, alphanumerics only."""
    return "".join(ch for ch in str(name or "").casefold() if ch.isalnum())


def _as_text(raw: str | bytes) -> str:
    return raw.decode("utf-8", errors="replace") if isinstance(raw, bytes) else raw


def _parse_online(text: str) -> bool | None:
    raw = text.strip()
    if raw in ("online", "offline"):
        return raw == "online"
    try:
        obj = json.loads(raw)
    except ValueError:
        return None
    if isinstance(obj, dict) and "state" in obj:
        return str(obj["state"]).lower() == "online"
    return None


class RelayShadow:
    """Read-only shadow of the cloud boiler relays, fed by one bridge prefix (``danfoss2mqtt``).

    ``ingest`` takes the bridge's messages (topic suffix after the prefix); ``evaluate`` advances
    the decisions and statistics and returns the ``bridge/relay_shadow`` payload. Thread-safe. It
    holds its own copy of the devices it reads, never the coordinator's fleet, so nothing read
    here can become the target of a coordinator write.
    """

    def __init__(
        self,
        *,
        source: str = DEFAULT_RELAY_SHADOW_SOURCE,
        rules: Sequence[RelayRule] = DEFAULT_RULES,
        input_stale_s: float = DEFAULT_INPUT_STALE_S,
        lag_tolerance_s: float = DEFAULT_LAG_TOLERANCE_S,
        max_gap_s: float = DEFAULT_MAX_GAP_S,
        valid_for_s: int = DEFAULT_SHADOW_VALID_S,
    ) -> None:
        if not rules or rules[0].name != BASELINE_RULE.name:
            rules = (BASELINE_RULE, *[r for r in rules if r.name != BASELINE_RULE.name])
        self._source = source
        self._rules = tuple(rules)
        self._stale_s = input_stale_s
        self._lag_s = lag_tolerance_s
        self._max_gap_s = max_gap_s
        self._valid_s = valid_for_s
        self._lock = threading.Lock()

        self._devices: dict[str, _Device] = {}  # normalized dev id -> device
        self._by_friendly: dict[str, str] = {}  # friendly name -> normalized dev id
        self._relay_rooms: dict[str, list[dict[str, Any]]] | None = None
        self._groups: list[dict[str, Any]] | None = None
        self._source_online: bool | None = None

        self._deciders: dict[str, dict[str, DeciderState]] = {}
        self._stats: dict[str, _RelayStats] = {}
        self._last: dict[str, _Sample] = {}
        self._last_eval: float | None = None
        self._since_wall: float | None = None

    # --- ingestion ------------------------------------------------------------------------------

    def ingest(self, suffix: str, raw: str | bytes, now: float) -> None:
        """Take one message of the source prefix (``suffix`` = topic after ``<source>/``)."""
        text = _as_text(raw)
        with self._lock:
            if suffix == "bridge/state":
                self._source_online = _parse_online(text)
            elif suffix == "bridge/devices":
                self._ingest_devices(text)
            elif suffix == "bridge/rooms":
                self._ingest_groups(text)
            elif suffix == "bridge/relays":
                self._ingest_relays(text)
            elif suffix.startswith("bridge/"):
                return
            elif suffix.endswith("/availability"):
                self._ingest_availability(suffix[: -len("/availability")], text, now)
            elif "/" not in suffix:
                self._ingest_state(suffix, text, now)

    def _entry(self, friendly: str) -> _Device | None:
        key = self._by_friendly.get(friendly)
        return self._devices.get(key) if key else None

    def _ingest_availability(self, friendly: str, text: str, now: float) -> None:
        entry = self._entry(friendly)
        if entry is not None:
            entry.available = _parse_online(text)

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
            dev = decode_z2m_descriptor(entry)
            if dev is None or dev.read_only or not (dev.is_head or dev.is_relay):
                continue
            key = normalize_address(dev.id)
            raw_meta = entry.get("danfoss")
            meta: dict[str, Any] = raw_meta if isinstance(raw_meta, dict) else {}
            old = self._devices.get(key)
            item = old if old is not None else _Device(dev=dev)
            item.dev.name = dev.name
            room_id = meta.get("room_id")
            item.room_id = str(room_id) if room_id not in (None, "") else None
            home_id = meta.get("home_id")
            item.home_id = str(home_id) if home_id not in (None, "") else None
            devices[key] = item
            by_friendly[str(entry.get("friendly_name") or dev.name)] = key
        self._devices = devices
        self._by_friendly = by_friendly

    def _ingest_groups(self, text: str) -> None:
        try:
            groups = json.loads(text)
        except ValueError:
            return
        if isinstance(groups, list):
            self._groups = [g for g in groups if isinstance(g, dict)]

    def _ingest_relays(self, text: str) -> None:
        try:
            relays = json.loads(text)
        except ValueError:
            return
        if not isinstance(relays, dict):
            return
        clean: dict[str, list[dict[str, Any]]] = {}
        for relay_id, rooms in relays.items():
            if not isinstance(rooms, list):
                continue
            clean[str(relay_id)] = [
                {
                    "room_id": str(r.get("room_id")),
                    "name": r.get("name"),
                    "linked": r.get("linked") is True,
                }
                for r in rooms
                if isinstance(r, dict) and r.get("room_id") is not None
            ]
        self._relay_rooms = clean

    def _ingest_state(self, friendly: str, text: str, now: float) -> None:
        entry = self._entry(friendly)
        if entry is None:
            return
        try:
            payload = json.loads(text)
        except ValueError:
            return
        if not isinstance(payload, dict):
            return
        decode_z2m_state(entry.dev, payload, now=now)
        # Freshness is that of the value that votes. The bridge leaves ``heat_required`` out of a
        # head's state when a poll did not read it: the previous value then ages, and turns
        # unknown after ``input_stale_s``, instead of passing for fresh.
        if entry.dev.is_relay or payload.get("heat_required") is not None:
            entry.seen_at = now

    # --- resolution -----------------------------------------------------------------------------

    def _heads_of_room(
        self, room_id: str, name: Any, relay_home: str | None
    ) -> tuple[list[_Device] | None, str | None]:
        """Heads of one linked Tuya room, and how they were found (None: not resolvable).

        Exact when the bridge publishes the heads' Tuya room (``danfoss.room_id``) for the
        relay's home (decided per home, so a home whose room map was never read falls back
        alone); otherwise by the room's name against the schedule groups of ``bridge/rooms`` (one
        match only, in the relay's home when known). The name path cannot see heads that are in
        no group.
        """
        heads = [d for d in self._devices.values() if d.dev.is_head]
        in_home = [d for d in heads if relay_home is None or d.home_id == relay_home]
        if any(d.room_id is not None for d in in_home):
            return [d for d in heads if d.room_id == room_id], RESOLVED_BY_ROOM_ID
        key = norm_name(name)
        if not key or self._groups is None:
            return None, None
        matches = [g for g in self._groups if norm_name(g.get("name")) == key]
        if relay_home is not None and len(matches) > 1:
            matches = [g for g in matches if str(g.get("home_id")) == relay_home]
        if len(matches) != 1:
            return None, None
        members = {normalize_address(str(m)) for m in matches[0].get("members") or []}
        found = [d for d in heads if normalize_address(d.dev.id) in members]
        return found, RESOLVED_BY_NAME

    def _head_vote(self, head: _Device, now: float) -> bool | None | str:
        online = head.dev.online and head.available is not False
        age = None if head.seen_at is None else now - head.seen_at
        return head_vote(
            online=online,
            heat_required=head.dev.heat_request,
            age_s=age,
            stale_s=self._stale_s,
            adaptation_only=head.dev.adaptation_only,
        )

    def _relay_real(self, relay: _Device | None, now: float) -> tuple[bool | None, str | None]:
        if relay is None or relay.dev.relay_on is None:
            return None, UNKNOWN_RELAY_STATE
        if relay.available is False or not relay.dev.online:
            return None, UNKNOWN_RELAY_OFFLINE
        if relay.seen_at is None or now - relay.seen_at > self._stale_s:
            return None, UNKNOWN_RELAY_STALE
        return relay.dev.relay_on, None

    # --- evaluation -----------------------------------------------------------------------------

    def evaluate(self, now: float, wall_ts: float) -> dict[str, Any]:
        """Advance every relay's decisions and statistics to ``now``; return the payload.

        ``now`` is monotonic seconds (intervals), ``wall_ts`` a Unix time (published timestamps).
        The interval since the previous call is credited to what was true at that call.
        """
        with self._lock:
            dt = 0.0 if self._last_eval is None else max(0.0, now - self._last_eval)
            if self._since_wall is None:
                self._since_wall = wall_ts
            relays_out: dict[str, Any] = {}
            relay_ids = sorted(self._relay_ids())
            for relay_id in relay_ids:
                relays_out[relay_id] = self._evaluate_relay(relay_id, now, wall_ts, dt)
            for gone in set(self._stats) - set(relay_ids):
                self._stats.pop(gone, None)
                self._deciders.pop(gone, None)
                self._last.pop(gone, None)
            self._last_eval = now
            return {
                "mode": "shadow",
                "writes": "none",
                "source": self._source,
                "source_online": self._source_online,
                "since": int(self._since_wall),
                "ts": int(wall_ts),
                "valid_for_s": self._valid_s,
                "input_stale_s": self._stale_s,
                "lag_tolerance_s": self._lag_s,
                "rules": {r.name: r.as_dict() for r in self._rules},
                "relays": relays_out,
            }

    def _relay_ids(self) -> set[str]:
        ids = {d.dev.id for d in self._devices.values() if d.dev.is_relay}
        if self._relay_rooms is not None:
            ids |= set(self._relay_rooms)
        return ids

    def _relay_device(self, relay_id: str) -> _Device | None:
        return self._devices.get(normalize_address(relay_id))

    def _evaluate_relay(self, relay_id: str, now: float, wall_ts: float, dt: float) -> Any:
        relay = self._relay_device(relay_id)
        stats = self._stats.setdefault(relay_id, _RelayStats())
        deciders = self._deciders.setdefault(relay_id, {})

        # 1. Credit the elapsed interval to the previous sample.
        prev = self._last.get(relay_id)
        if prev is not None and dt > 0:
            self._account(stats, prev, min(dt, self._max_gap_s))
            if dt > self._max_gap_s:
                gap = dt - self._max_gap_s
                stats.observed_s += gap
                stats.unknown_s[UNKNOWN_GAP] = stats.unknown_s.get(UNKNOWN_GAP, 0.0) + gap

        # 2. Current inputs.
        real, real_reason = self._relay_real(relay, now)
        rooms_view: list[dict[str, Any]] = []
        demands: list[bool | None] = []
        links = None if self._relay_rooms is None else self._relay_rooms.get(relay_id)
        for room in links or []:
            view: dict[str, Any] = {
                "room_id": room["room_id"],
                "name": room["name"],
                "linked": room["linked"],
            }
            if room["linked"]:
                heads, how = self._heads_of_room(
                    room["room_id"], room["name"], relay.home_id if relay else None
                )
                votes = [] if heads is None else [self._head_vote(h, now) for h in heads]
                if heads is None:
                    demand: bool | None = None
                elif not heads and how in (RESOLVED_BY_ROOM_ID, RESOLVED_BY_STORE):
                    demand = False  # known to hold no head: nothing in it can call
                else:
                    demand = room_demand(votes)
                demands.append(demand)
                view.update(
                    {
                        "calling": demand,
                        "resolved_by": how,
                        "heads": None if heads is None else len(heads),
                        "heads_calling": sum(1 for v in votes if v is True),
                        "heads_unknown": sum(1 for v in votes if v is None),
                        "heads_offline": sum(1 for v in votes if v == "offline"),
                        # Heads asking for heat whose demand is discounted (adaptation run).
                        "heads_adaptation_only": sum(
                            1
                            for h, v in zip(heads or [], votes, strict=True)
                            if v is False and h.dev.heat_request
                        ),
                    }
                )
            rooms_view.append(view)

        if self._source_online is False:
            reason: str | None = UNKNOWN_SOURCE_OFFLINE
            demand_by_rule: dict[str, bool | None] = {r.name: None for r in self._rules}
            real = None
        elif links is None:
            reason = UNKNOWN_LINKS
            demand_by_rule = {r.name: None for r in self._rules}
        else:
            demand_by_rule = {
                r.name: relay_demand(demands, r.min_rooms_calling) for r in self._rules
            }
            reason = real_reason
            if reason is None and demand_by_rule[BASELINE_RULE.name] is None:
                reason = UNKNOWN_DEMAND

        outputs: dict[str, bool | None] = {}
        for rule in self._rules:
            state = step_decision(
                deciders.get(rule.name, DeciderState()), demand_by_rule[rule.name], now, rule
            )
            deciders[rule.name] = state
            outputs[rule.name] = state.output if demand_by_rule[rule.name] is not None else None

        if prev is not None and prev.real is not None and real is not None and prev.real != real:
            stats.real_switches += 1
        sample = _Sample(real=real, outputs=outputs, reason=reason)
        self._last[relay_id] = sample
        baseline = outputs[BASELINE_RULE.name]
        # A disagreement episode runs from the first disagreeing sample to the first one that is
        # no longer a known disagreement (agreement, or unknown).
        if stats.open_episode is not None and (
            baseline is None or real is None or baseline == real
        ):
            self._close_episode(stats, now, wall_ts)
        if (
            stats.open_episode is None
            and baseline is not None
            and real is not None
            and baseline != real
        ):
            calling = [str(v["name"]) for v in rooms_view if v.get("calling") is True]
            stats.open_episode = (now, wall_ts, baseline, real, calling)

        return {
            "name": relay.dev.name if relay else None,
            "reported": None if real is None else ("ON" if real else "OFF"),
            "wanted": {name: out for name, out in outputs.items()},
            "agree": None if baseline is None or real is None else baseline == real,
            "unknown_reason": reason,
            "rooms": rooms_view,
            "stats": self._stats_dict(stats),
            "variants": {
                r.name: stats.variants.get(r.name, _VariantStats()).as_dict(
                    deciders[r.name].switches
                )
                for r in self._rules
            },
        }

    @staticmethod
    def _account(stats: _RelayStats, prev: _Sample, dt: float) -> None:
        stats.observed_s += dt
        baseline = prev.outputs.get(BASELINE_RULE.name)
        if prev.real is not None and prev.real:
            stats.real_on_s += dt
        if prev.real is None or baseline is None:
            key = prev.reason or UNKNOWN_DEMAND
            stats.unknown_s[key] = stats.unknown_s.get(key, 0.0) + dt
        elif baseline == prev.real:
            stats.agree_s += dt
        else:
            stats.disagree_s += dt
        for name, out in prev.outputs.items():
            if out is None or prev.real is None:
                continue
            var = stats.variants.setdefault(name, _VariantStats())
            var.known_s += dt
            if out:
                var.on_s += dt
            if prev.real:
                var.real_on_s += dt

    def _close_episode(self, stats: _RelayStats, end: float, end_wall: float) -> None:
        assert stats.open_episode is not None
        start, start_wall, baseline, real, calling = stats.open_episode
        stats.open_episode = None
        duration = max(0.0, end - start)
        stats.episodes += 1
        if duration <= self._lag_s:
            stats.tolerated_s += duration
            return
        stats.long_episodes += 1
        stats.last_episodes.append(
            {
                "start": int(start_wall),
                "end": int(end_wall),
                "duration_s": round(duration),
                "baseline": "ON" if baseline else "OFF",
                "reported": "ON" if real else "OFF",
                "rooms_calling": calling,
            }
        )
        del stats.last_episodes[:-MAX_EPISODES_KEPT]

    @staticmethod
    def _stats_dict(stats: _RelayStats) -> dict[str, Any]:
        known = stats.agree_s + stats.disagree_s
        return {
            "observed_s": round(stats.observed_s),
            "known_s": round(known),
            "agree_s": round(stats.agree_s),
            "disagree_s": round(stats.disagree_s),
            "lag_s": round(stats.tolerated_s),
            "agreement": _ratio(stats.agree_s, known),
            "agreement_lag_tolerant": _ratio(stats.agree_s + stats.tolerated_s, known),
            "unknown_s": {k: round(v) for k, v in sorted(stats.unknown_s.items())},
            "real_on_s": round(stats.real_on_s),
            "real_switches": stats.real_switches,
            "episodes": stats.episodes,
            "long_episodes": stats.long_episodes,
            "open_episode_since": (
                None if stats.open_episode is None else int(stats.open_episode[1])
            ),
            "last_episodes": list(stats.last_episodes),
        }

    @staticmethod
    def decisions(payload: Mapping[str, Any]) -> dict[str, Any]:
        """The decision part of a payload (no counters): it changes only when a decision does."""
        relays = payload.get("relays") or {}
        return {
            rid: (r.get("reported"), r.get("wanted"), r.get("agree"), r.get("unknown_reason"))
            for rid, r in relays.items()
        }
