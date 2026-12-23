"""Synthetic tests for a boiler relay paired to Zigbee2MQTT: read side and coordinator wiring.

No network, no real identifiers, names or keys. The relay is a *generic* Zigbee2MQTT device (no
definition exists for the Danfoss 014G2479): an on/off ``state``, maybe on an endpoint.
"""

from __future__ import annotations

import ast
import json
from argparse import Namespace
from pathlib import Path
from typing import Any

import pytest

from pydanfoss_cloud import relay_z2m as rz
from pydanfoss_cloud.bridge_daemon import _topic_matches
from pydanfoss_cloud.relay_drive import DriveSettings
from pydanfoss_cloud.relay_z2m import (
    DEFAULT_DRIVE_RULE,
    StoreRoom,
    Z2mRelayConfig,
    Z2mRelayShadow,
    parse_relay_state,
    parse_z2m_relays,
)
from pydanfoss_cloud.room_coordinator import (
    RoomCoordinator,
    load_coordinator_config,
    parse_drive_rule,
)
from pydanfoss_cloud.room_store import RoomStore, normalize_address

RELAY_IEEE = "0x00000000000000aa"
HEAD_1 = "0x0000000000000001"
HEAD_2 = "0x0000000000000002"
HEAD_3 = "0x0000000000000003"


def _generic_relay(friendly: str = "Relay Z") -> dict[str, Any]:
    """What Zigbee2MQTT may list for an unknown on/off device (generated definition)."""
    return {
        "friendly_name": friendly,
        "ieee_address": RELAY_IEEE,
        "type": "Router",
        "supported": True,
        "definition": {
            "vendor": "_TZ3000_example",
            "model": "TS0001",
            "description": "Automatically generated definition",
            "exposes": [{"type": "switch", "features": [{"property": "state"}]}],
        },
    }


def _head(friendly: str, ieee: str) -> dict[str, Any]:
    return {
        "friendly_name": friendly,
        "ieee_address": ieee,
        "definition": {"vendor": "Danfoss", "model": "014G2461"},
    }


DEVICES = [
    {"friendly_name": "Coordinator", "ieee_address": "0x00000000000000ff", "type": "Coordinator"},
    _generic_relay(),
    _head("Head 1", HEAD_1),
    _head("Head 2", HEAD_2),
    _head("Head 3", HEAD_3),
]
ROOMS = [
    StoreRoom("room_a", "Room A", (HEAD_1, HEAD_2)),
    StoreRoom("room_b", "Room B", (HEAD_3,)),
    StoreRoom("room_c", "Room C", ()),
]

# --- configuration and tolerant parsing ----------------------------------------------------------


def test_parse_z2m_relays() -> None:
    assert parse_z2m_relays(None) == ()
    cfg = parse_z2m_relays([{"device": "Relay Z", "rooms": ["room_a", "room_a", "room_b"]}])
    assert cfg == (Z2mRelayConfig("Relay Z", ("room_a", "room_b")),)
    assert cfg[0].drive is False and cfg[0].state_key == "state"
    text = json.dumps([{"device": RELAY_IEEE, "rooms": "room_a,room_b", "drive": True}])
    assert parse_z2m_relays(text)[0].drive is True
    for bad in (
        {"device": "Relay Z"},
        {"device": "Relay Z", "rooms": []},
        {"device": "", "rooms": ["a"]},
        {"device": "Bat A/Relay", "rooms": ["a"]},
        {"device": "Relay Z", "rooms": ["a"], "drive": "yes"},
        {"device": "Relay Z", "rooms": ["a"], "state_key": "power"},
    ):
        with pytest.raises(ValueError):
            parse_z2m_relays([bad])
    with pytest.raises(ValueError):
        parse_z2m_relays([{"device": "R", "rooms": ["a"]}, {"device": "R", "rooms": ["b"]}])


@pytest.mark.parametrize(
    ("payload", "key", "expected"),
    [
        ({"state": "ON"}, "state", (True, "state")),
        ({"state": "off", "linkquality": 80}, "state", (False, "state")),
        ({"state": True}, "state", (True, "state")),
        ({"state": "TOGGLE"}, "state", (None, None)),
        ({"state": 1.5}, "state", (None, None)),
        ({"state_l1": "ON", "linkquality": 80}, "state", (True, "state_l1")),
        ({"state_l1": "ON", "state_l2": "OFF"}, "state", (None, None)),  # ambiguous
        ({"relay_on": False}, "state", (False, "relay_on")),
        ({"linkquality": 80}, "state", (None, None)),
        ({"state_l2": "OFF"}, "state_l2", (False, "state_l2")),
        ({"state": "ON"}, "state_l2", (None, None)),  # a configured key is not second-guessed
    ],
)
def test_parse_relay_state(payload: dict[str, Any], key: str, expected: tuple[Any, Any]) -> None:
    assert parse_relay_state(payload, key) == expected


def test_parse_drive_rule() -> None:
    assert parse_drive_rule(None) == DEFAULT_DRIVE_RULE
    rule = parse_drive_rule({"on_delay_s": 0, "min_rooms_calling": 2})
    assert rule.name == "drive" and rule.on_delay_s == 0 and rule.min_rooms_calling == 2
    assert rule.off_delay_s == DEFAULT_DRIVE_RULE.off_delay_s
    with pytest.raises(ValueError):
        parse_drive_rule({"off_dealy_s": 5})
    with pytest.raises(ValueError):
        parse_drive_rule({"min_rooms_calling": 0})


# --- tracker -------------------------------------------------------------------------------------


def _tracker(device: str = "Relay Z", **kw: Any) -> Z2mRelayShadow:
    cfg = Z2mRelayConfig(device, ("room_a", "room_b", "room_c"), **kw)
    sh = Z2mRelayShadow([cfg], input_stale_s=7200)
    sh.ingest("bridge/state", json.dumps({"state": "online"}), 0)
    sh.ingest("bridge/devices", json.dumps(DEVICES), 0)
    return sh


def _heads(sh: Z2mRelayShadow, now: float, calls: dict[str, bool]) -> None:
    for name in ("Head 1", "Head 2", "Head 3"):
        payload = {"heat_required": calls.get(name, False), "local_temperature": 19.5}
        sh.ingest(name, json.dumps(payload), now)


def _relay(sh: Z2mRelayShadow, relay_id: str = "Relay Z", now: float = 0.0) -> dict[str, Any]:
    out: dict[str, Any] = sh.evaluate_rooms(ROOMS, now, 1_766_300_000 + now)["relays"][relay_id]
    return out


@pytest.mark.parametrize("device", ["Relay Z", RELAY_IEEE, "0x00000000000000AA"])
def test_generic_relay_is_found_by_configuration_only(device: str) -> None:
    sh = _tracker(device)
    sh.ingest("Relay Z", json.dumps({"state": "OFF", "linkquality": 120}), 0)
    _heads(sh, 0, {"Head 3": True})
    relay = _relay(sh, device)
    assert relay["name"] == "Relay Z" and relay["reported"] == "OFF"
    assert relay["wanted"]["baseline"] is True and relay["agree"] is False
    rooms = {r["room_id"]: r for r in relay["rooms"]}
    assert rooms["room_b"]["calling"] is True and rooms["room_b"]["resolved_by"] == "store"
    assert rooms["room_a"]["calling"] is False and rooms["room_a"]["heads"] == 2
    assert rooms["room_c"]["calling"] is False and rooms["room_c"]["heads"] == 0
    inp = sh.relay_input(device)
    assert inp.present and inp.friendly == "Relay Z" and inp.reported is False


def test_unconfigured_generic_device_is_ignored() -> None:
    sh = Z2mRelayShadow([Z2mRelayConfig("Other", ("room_a",))])
    sh.ingest("bridge/devices", json.dumps(DEVICES), 0)
    sh.ingest("Relay Z", json.dumps({"state": "ON"}), 0)
    relay = _relay(sh, "Other")
    assert relay["name"] is None and relay["unknown_reason"] == "relay_state_unknown"
    assert sh.relay_input("Other").present is False


def test_relay_state_does_not_age_but_availability_counts() -> None:
    sh = _tracker()
    sh.ingest("Relay Z", json.dumps({"state": "ON"}), 0)
    _heads(sh, 0, {"Head 1": True})
    _heads(sh, 86_000, {"Head 1": True})
    assert _relay(sh, now=86_400)["reported"] == "ON"  # a day without a report: still known
    sh.ingest("Relay Z/availability", json.dumps({"state": "offline"}), 86_400)
    relay = _relay(sh, now=86_401)
    assert relay["reported"] is None and relay["unknown_reason"] == "relay_offline"
    assert sh.relay_input("Relay Z").reported is None


def test_message_without_state_learns_nothing() -> None:
    sh = _tracker()
    sh.ingest("Relay Z", json.dumps({"linkquality": 90}), 0)
    assert _relay(sh)["reported"] is None
    sh.ingest("Relay Z", json.dumps({"state_l1": "ON"}), 5)
    assert _relay(sh, now=5)["reported"] == "ON"
    assert sh.relay_input("Relay Z").state_key == "state_l1"


def test_heads_go_stale_after_two_hours_and_missing_members_are_unknown() -> None:
    sh = _tracker()
    sh.ingest("Relay Z", json.dumps({"state": "OFF"}), 0)
    _heads(sh, 0, {})
    assert _relay(sh, now=7000)["wanted"]["baseline"] is False
    relay = _relay(sh, now=7300)
    assert relay["wanted"]["baseline"] is None and relay["unknown_reason"] == "demand_unknown"

    rooms = [*ROOMS[:2], StoreRoom("room_c", "Room C", ("0x00000000000000cc",))]
    _heads(sh, 7400, {})
    out = sh.evaluate_rooms(rooms, 7400, 0)["relays"]["Relay Z"]
    room_c = next(r for r in out["rooms"] if r["room_id"] == "room_c")
    assert room_c["calling"] is None and room_c["heads_unknown"] == 1  # not in Zigbee2MQTT


def test_room_missing_from_the_store_is_unknown_never_idle() -> None:
    sh = _tracker()
    sh.ingest("Relay Z", json.dumps({"state": "OFF"}), 0)
    _heads(sh, 0, {})
    out = sh.evaluate_rooms(ROOMS[:2], 0, 0)["relays"]["Relay Z"]
    room_c = next(r for r in out["rooms"] if r["room_id"] == "room_c")
    assert room_c["calling"] is None and room_c["resolved_by"] is None
    assert out["wanted"]["baseline"] is None


def test_source_offline_and_invalidation() -> None:
    sh = _tracker()
    sh.ingest("Relay Z", json.dumps({"state": "ON"}), 0)
    _heads(sh, 0, {"Head 1": True})
    assert _relay(sh)["wanted"]["baseline"] is True
    sh.invalidate_inputs()
    relay = _relay(sh, now=1)
    assert relay["reported"] is None and relay["wanted"]["baseline"] is None
    sh.ingest("bridge/state", json.dumps({"state": "offline"}), 2)
    assert _relay(sh, now=2)["unknown_reason"] == "source_offline"


def test_rules_include_the_drive_rule_last() -> None:
    sh = _tracker()
    payload = sh.evaluate_rooms(ROOMS, 0, 0)
    assert list(payload["rules"]) == ["baseline", "min_rooms_2", "hysteresis", "drive"]
    assert payload["relays_config"]["Relay Z"]["drive"] is False


def test_relay_z2m_module_has_no_write_path() -> None:
    tree = ast.parse(Path(rz.__file__).read_text(encoding="utf-8"))
    imported = {n.module or "" for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)} | {
        a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names
    }
    assert not any("mqtt" in m or "bridge_daemon" in m or "relay_drive" in m for m in imported)
    calls = {
        n.func.attr
        for n in ast.walk(tree)
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
    }
    assert not calls & {"publish", "encode_z2m_set_command"}


# --- coordinator wiring --------------------------------------------------------------------------


class FakeTransport:
    def __init__(self) -> None:
        self.published: list[tuple[str, str, bool]] = []
        self.subs: list[tuple[str, Any]] = []
        self.connected: bool = True

    def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
        self.published.append((topic, payload, retain))

    def subscribe(self, topic: str, callback: Any) -> None:
        self.subs.append((topic, callback))

    def inject(self, topic: str, payload: Any) -> None:
        text = payload if isinstance(payload, str) else json.dumps(payload)
        for sub, cb in self.subs:
            if _topic_matches(sub, topic):
                cb(topic, text)

    def last(self, topic: str) -> str | None:
        for t, p, _r in reversed(self.published):
            if t == topic:
                return p
        return None

    def relay_commands(self) -> list[tuple[str, str]]:
        return [(t, p) for t, p, _r in self.published if t.startswith("zigbee2mqtt/")]


def _store() -> RoomStore:
    store = RoomStore()
    store.create("Room A", "zigbee2mqtt", members=[HEAD_1, HEAD_2], room_id="room_a")
    store.create("Room B", "zigbee2mqtt", members=[HEAD_3], room_id="room_b")
    return store


def _coordinator(
    *, drive: bool = False, relay_drive_flag: bool = False, **kw: Any
) -> tuple[FakeTransport, RoomCoordinator]:
    tx = FakeTransport()
    relays = (Z2mRelayConfig("Relay Z", ("room_a", "room_b"), drive=relay_drive_flag),)
    coord = RoomCoordinator(
        tx,
        _store(),
        tick_interval_s=0,
        monotonic_fn=lambda: 0.0,
        relays_z2m=relays,
        relay_drive=drive,
        relay_drive_rule=parse_drive_rule(
            {"on_delay_s": 0, "off_delay_s": 0, "min_on_s": 0, "min_off_s": 0}
        ),
        relay_drive_settings=DriveSettings(min_switch_interval_s=0),
        **kw,
    )
    return tx, coord


def _feed_z2m(tx: FakeTransport, relay_state: str | None, calls: dict[str, bool]) -> None:
    tx.inject("zigbee2mqtt/bridge/state", {"state": "online"})
    tx.inject("zigbee2mqtt/bridge/devices", DEVICES)
    if relay_state is not None:
        tx.inject("zigbee2mqtt/Relay Z", {"state": relay_state})
    for name in ("Head 1", "Head 2", "Head 3"):
        tx.inject(f"zigbee2mqtt/{name}", {"heat_required": calls.get(name, False)})


def _bridge_relays(tx: FakeTransport) -> dict[str, Any]:
    out: dict[str, Any] = json.loads(tx.last("danfoss-rooms/bridge/relays") or "{}")
    return out


def test_z2m_relay_read_only_by_default_never_commands(monkeypatch: pytest.MonkeyPatch) -> None:
    def _boom(*_a: Any, **_k: Any) -> None:
        raise AssertionError("a relay must never be commanded while the drive is off")

    monkeypatch.setattr(RoomCoordinator, "_publish_relay_command", _boom)
    tx, coord = _coordinator(relay_drive_flag=True)  # per-relay flag alone is not enough
    coord.start()
    for t, (state, calls) in enumerate(
        [("OFF", {}), ("OFF", {"Head 1": True}), ("ON", {}), (None, {"Head 3": True})]
    ):
        _feed_z2m(tx, state, calls)
        coord.tick(now=t * 4000.0)
    assert tx.relay_commands() == []
    payload = _bridge_relays(tx)
    assert payload["mode"] == "shadow" and payload["writes"] == "none"
    drive = payload["relays"]["Relay Z"]["drive"]
    assert drive["armed"] is False and drive["would_command"] == "ON"
    # The danfoss2mqtt shadow keeps running alongside (other relays stay on their gateway).
    assert tx.last("danfoss-rooms/bridge/relay_shadow") is not None


def test_global_switch_without_relay_flag_is_refused_and_flag_without_switch_is_inert() -> None:
    with pytest.raises(ValueError):
        _coordinator(drive=True, relay_drive_flag=False)
    with pytest.raises(ValueError):
        _coordinator(relay_shadow=False)
    tx, coord = _coordinator(drive=False, relay_drive_flag=True)
    coord.start()
    _feed_z2m(tx, "OFF", {"Head 1": True})
    coord.tick(now=0)
    assert tx.relay_commands() == []


def test_armed_drive_commands_only_its_relay_with_a_read_back() -> None:
    tx, coord = _coordinator(drive=True, relay_drive_flag=True)
    coord.start()
    _feed_z2m(tx, "OFF", {"Head 1": True})
    coord.tick(now=0)
    assert tx.relay_commands() == [
        ("zigbee2mqtt/Relay Z/set", json.dumps({"state": "ON"})),
        ("zigbee2mqtt/Relay Z/get", json.dumps({"state": ""})),
    ]
    for topic, _p, retain in tx.published:
        if topic.startswith("zigbee2mqtt/"):
            assert topic.startswith("zigbee2mqtt/Relay Z/") and retain is False
    payload = _bridge_relays(tx)
    assert payload["mode"] == "drive" and payload["writes"] == "relay"
    drive = payload["relays"]["Relay Z"]["drive"]
    assert drive["commanded"] == "ON" and drive["reported"] == "OFF"  # never inferred
    assert drive["pending"]["target"] == "ON"
    # The relay answers: confirmed.
    tx.inject("zigbee2mqtt/Relay Z", {"state": "ON"})
    coord.tick(now=15)
    drive = _bridge_relays(tx)["relays"]["Relay Z"]["drive"]
    assert drive["last_result"] == "confirmed" and drive["reported"] == "ON"
    # No head of the coordinator's rooms was written.
    assert not [t for t, _p, _r in tx.published if t.endswith("/set") and "Head" in t]


def test_armed_drive_uses_the_endpoint_key_the_relay_reports() -> None:
    tx, coord = _coordinator(drive=True, relay_drive_flag=True)
    coord.start()
    tx.inject("zigbee2mqtt/bridge/state", {"state": "online"})
    tx.inject("zigbee2mqtt/bridge/devices", DEVICES)
    tx.inject("zigbee2mqtt/Relay Z", {"state_l1": "OFF"})
    for name in ("Head 1", "Head 2", "Head 3"):
        tx.inject(f"zigbee2mqtt/{name}", {"heat_required": name == "Head 1"})
    coord.tick(now=0)
    assert ("zigbee2mqtt/Relay Z/set", json.dumps({"state_l1": "ON"})) in tx.relay_commands()


def test_broker_reconnect_invalidates_inputs_and_resends() -> None:
    tx, coord = _coordinator(drive=True, relay_drive_flag=True)
    coord.start()
    _feed_z2m(tx, "OFF", {"Head 1": True})
    coord.tick(now=0)
    tx.inject("zigbee2mqtt/Relay Z", {"state": "ON"})
    coord.tick(now=15)
    n = len(tx.relay_commands())
    coord.on_broker_reconnect()
    coord.tick(now=30)
    relay = _bridge_relays(tx)["relays"]["Relay Z"]
    assert relay["wanted"]["drive"] is None  # inputs unknown until reported again
    assert relay["drive"]["reason"] == "hold_unknown"
    # The last commanded state is asserted again at once (design §5.3), with a read of the state.
    assert tx.relay_commands()[n:] == [
        ("zigbee2mqtt/Relay Z/set", json.dumps({"state": "ON"})),
        ("zigbee2mqtt/Relay Z/get", json.dumps({"state": ""})),
    ]
    tx.inject("zigbee2mqtt/Relay Z", {"state": "ON"})
    coord.tick(now=45)
    assert _bridge_relays(tx)["relays"]["Relay Z"]["drive"]["last_result"] == "confirmed"


def test_reconnect_keeps_a_retained_state_redelivered_before_the_tick() -> None:
    tx = FakeTransport()
    clock = {"t": 0.0}
    coord = RoomCoordinator(
        tx,
        _store(),
        tick_interval_s=0,
        monotonic_fn=lambda: clock["t"],
        relays_z2m=(Z2mRelayConfig("Relay Z", ("room_a", "room_b")),),
    )
    coord.start()
    _feed_z2m(tx, "OFF", {})
    coord.tick(now=0)
    # Broker outage; on reconnection the broker redelivers the relay's retained state (and the
    # heads report), then the next tick notices the reconnection.
    tx.connected = False
    coord.tick(now=15)
    tx.connected = True
    clock["t"] = 20.0
    tx.inject("zigbee2mqtt/Relay Z", {"state": "ON"})
    for name in ("Head 1", "Head 2", "Head 3"):
        tx.inject(f"zigbee2mqtt/{name}", {"heat_required": False})
    coord.tick(now=30)
    relay = _bridge_relays(tx)["relays"]["Relay Z"]
    assert relay["reported"] == "ON"  # kept: received after the last tick before the outage
    assert relay["wanted"]["baseline"] is False


def test_relay_never_reported_after_start_shows_state_unknown() -> None:
    tx, coord = _coordinator()
    coord.start()
    _feed_z2m(tx, None, {})  # Zigbee2MQTT does not retain the relay's state: nothing comes
    coord.tick(now=0)
    coord.tick(now=700)
    drive = _bridge_relays(tx)["relays"]["Relay Z"]["drive"]
    assert drive["reported"] is None
    assert drive["alarms"] == ["relay_state_unknown"]


def test_rooms_on_another_prefix_do_not_count() -> None:
    tx = FakeTransport()
    store = RoomStore()
    store.create("Cloud room", "danfoss2mqtt", members=[HEAD_1], room_id="room_a")
    coord = RoomCoordinator(
        tx,
        store,
        tick_interval_s=0,
        monotonic_fn=lambda: 0.0,
        relays_z2m=(Z2mRelayConfig("Relay Z", ("room_a",)),),
    )
    coord.start()
    _feed_z2m(tx, "OFF", {"Head 1": True})
    coord.tick(now=0)
    relay = _bridge_relays(tx)["relays"]["Relay Z"]
    assert relay["wanted"]["baseline"] is None


def test_config_options(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for key in list(__import__("os").environ):
        if key.startswith("DANFOSS_"):
            monkeypatch.delenv(key, raising=False)
    cfg = load_coordinator_config(Namespace(options=None))
    assert cfg.relays_z2m == () and cfg.relay_drive is False
    assert cfg.relay_z2m_input_stale_s == 7200
    assert cfg.relay_drive_settings == DriveSettings()
    opts = tmp_path / "options.json"
    opts.write_text(
        json.dumps(
            {
                "relays_z2m": [{"device": "Relay Z", "rooms": ["room_a"], "drive": True}],
                "relay_drive": True,
                "relay_drive_fail_state": "ON",
                "relay_drive_min_switch_interval_s": 600,
                "relay_drive_rule": {"min_rooms_calling": 2},
            }
        ),
        encoding="utf-8",
    )
    cfg = load_coordinator_config(Namespace(options=str(opts)))
    assert cfg.relay_drive is True and cfg.relays_z2m[0].drive is True
    assert cfg.relay_drive_settings.min_switch_interval_s == 600
    assert cfg.relay_drive_settings.fail_state is True
    assert cfg.relay_drive_rule.min_rooms_calling == 2
    monkeypatch.setenv("DANFOSS_RELAY_DRIVE_FAIL_STATE", "maybe")
    with pytest.raises(ValueError):
        load_coordinator_config(Namespace(options=None))


# --- start and reconnection: the retained relay state must survive --------------------------------


def _restartable(
    *, generation: int | None
) -> tuple[FakeTransport, RoomCoordinator, dict[str, float]]:
    """A coordinator on a moving clock; ``generation`` as the paho transport counts connections."""
    tx = FakeTransport()
    if generation is not None:
        tx.connect_generation = generation  # type: ignore[attr-defined]
    clock = {"t": 100.0}
    coord = RoomCoordinator(
        tx,
        _store(),
        tick_interval_s=15,
        monotonic_fn=lambda: clock["t"],
        relays_z2m=(Z2mRelayConfig("Relay Z", ("room_a", "room_b")),),
    )
    coord._tick_loop = lambda: None  # type: ignore[method-assign]  # ticks driven by the test
    return tx, coord, clock


def _reported(tx: FakeTransport) -> Any:
    return _bridge_relays(tx)["relays"]["Relay Z"]["reported"]


@pytest.mark.parametrize("generation", [0, None])
def test_first_connection_after_start_keeps_the_retained_state(
    generation: int | None, caplog: pytest.LogCaptureFixture
) -> None:
    """The broker accepts the connection only after ``start()``: not a reconnection.

    ``None``: a transport without a connection counter (``connected`` edge only).
    """
    caplog.set_level("INFO")
    tx, coord, clock = _restartable(generation=generation)
    tx.connected = False
    coord.start()
    clock["t"] += 1
    tx.connected = True
    if generation is not None:
        tx.connect_generation = 1  # type: ignore[attr-defined]
    _feed_z2m(tx, "OFF", {})
    before = sum(t == "danfoss-rooms/bridge/rooms" for t, _p, _r in tx.published)
    clock["t"] += 14
    coord.tick()
    assert _reported(tx) == "OFF"
    # What was sent before the connection may be lost: the full state is still sent again.
    assert sum(t == "danfoss-rooms/bridge/rooms" for t, _p, _r in tx.published) == before + 1
    if generation is not None:
        assert "reconnected" not in caplog.text


def test_reconnection_before_the_first_tick_keeps_the_redelivered_state() -> None:
    tx, coord, clock = _restartable(generation=0)
    coord.start()
    clock["t"] += 5
    tx.connect_generation = 2  # type: ignore[attr-defined]  # connected, lost, connected again
    _feed_z2m(tx, "OFF", {})
    clock["t"] += 10
    coord.tick()
    assert _reported(tx) == "OFF"


@pytest.mark.parametrize("redelivered", [True, False])
def test_real_reconnection_forgets_the_state_unless_redelivered(redelivered: bool) -> None:
    tx, coord, clock = _restartable(generation=1)
    coord.start()
    _feed_z2m(tx, "OFF", {})
    clock["t"] += 15
    coord.tick()
    assert _reported(tx) == "OFF"
    clock["t"] += 5
    tx.connect_generation = 2  # type: ignore[attr-defined]
    if redelivered:
        tx.inject("zigbee2mqtt/Relay Z", {"state": "ON"})
    clock["t"] += 10
    coord.tick()
    assert _reported(tx) == ("ON" if redelivered else None)


def test_retained_state_received_before_the_device_list_is_kept() -> None:
    """Retained messages come in no guaranteed order: the state may precede ``bridge/devices``."""
    cfg = Z2mRelayConfig("Relay Z", ("room_a", "room_b", "room_c"))
    sh = Z2mRelayShadow([cfg], input_stale_s=7200)
    sh.ingest("Relay Z", json.dumps({"state": "ON"}), 1)
    sh.ingest("Relay Z", json.dumps({"state": "OFF"}), 2)
    sh.ingest("Head 1", json.dumps({"heat_required": True}), 2)
    sh.ingest("Unknown plug", json.dumps({"state": "ON"}), 2)
    assert _relay(sh, now=3)["reported"] is None
    sh.ingest("bridge/devices", json.dumps(DEVICES), 4)
    relay = _relay(sh, now=5)
    assert relay["reported"] == "OFF" and relay["wanted"]["baseline"] is True
    assert sh.relay_input("Relay Z").seen_at == 2  # when received, not when the list came
    # Applied once: a later list does not bring the early state back over a newer one.
    sh.ingest("Relay Z", json.dumps({"state": "ON"}), 6)
    sh.ingest("bridge/devices", json.dumps(DEVICES), 7)
    assert _relay(sh, now=8)["reported"] == "ON"


def test_availability_received_before_the_device_list_is_kept() -> None:
    sh = Z2mRelayShadow([Z2mRelayConfig("Relay Z", ("room_a",))])
    sh.ingest("Relay Z/availability", json.dumps({"state": "offline"}), 1)
    sh.ingest("Relay Z", json.dumps({"state": "ON"}), 1)
    sh.ingest("bridge/devices", json.dumps(DEVICES), 2)
    relay = _relay(sh, now=3)
    assert relay["reported"] is None and relay["unknown_reason"] == "relay_offline"


def test_early_state_is_forgotten_by_a_reconnection_too() -> None:
    sh = Z2mRelayShadow([Z2mRelayConfig("Relay Z", ("room_a",))])
    sh.ingest("Relay Z", json.dumps({"state": "ON"}), 1)
    sh.invalidate_inputs(before=5)
    sh.ingest("bridge/devices", json.dumps(DEVICES), 6)
    assert _relay(sh, now=7)["reported"] is None


# --- the relay as Zigbee2MQTT interviews it: Danfoss BRL01, generated definition ------------------


def test_interviewed_relay_never_enters_the_fleet_nor_counts_as_a_head() -> None:
    entry = _generic_relay()
    entry.update(supported=False, manufacturer="Danfoss", model_id="BRL01")
    entry["definition"].update(vendor="Danfoss", model="BRL01", source="generated")
    devices = [entry if d["friendly_name"] == "Relay Z" else d for d in DEVICES]
    tx, coord = _coordinator()
    coord.start()
    tx.inject("zigbee2mqtt/bridge/devices", devices)
    tx.inject("zigbee2mqtt/Relay Z", {"state": "OFF"})
    assert set(coord._fleet) == {normalize_address(h) for h in (HEAD_1, HEAD_2, HEAD_3)}
    coord.tick(now=0)
    assert _reported(tx) == "OFF"
    # Not configured: ignored by the shadow too, never read as a head.
    sh = Z2mRelayShadow([Z2mRelayConfig("Other", ("room_a",))])
    sh.ingest("bridge/devices", json.dumps(devices), 0)
    assert normalize_address(RELAY_IEEE) not in sh._devices
