"""Synthetic tests for the boiler relay shadow mode (no network, no real ids, names or keys).

The shadow computes what the coordinator *would* decide for each cloud boiler relay and compares
it with the reported relay. Its central guarantee — it never writes anything but its own
``<base>/bridge/relay_shadow`` topic — is asserted from three sides: the module has no write
import, the coordinator's write functions are made to explode, and every published topic is
checked.
"""

from __future__ import annotations

import ast
import json
from argparse import Namespace
from pathlib import Path
from typing import Any

import pytest

from pydanfoss_cloud import relay_shadow as rs
from pydanfoss_cloud import room_coordinator as rc
from pydanfoss_cloud.bridge_daemon import StandaloneDanfoss2MqttDaemon, _topic_matches
from pydanfoss_cloud.decode import DanfossDevice
from pydanfoss_cloud.relay_shadow import (
    BASELINE_RULE,
    DEFAULT_RULES,
    DeciderState,
    RelayRule,
    RelayShadow,
    head_vote,
    parse_rules,
    relay_demand,
    room_demand,
    step_decision,
)
from pydanfoss_cloud.room_coordinator import RoomCoordinator, load_coordinator_config
from pydanfoss_cloud.room_store import RoomStore

HYST = RelayRule("hysteresis", on_delay_s=120, off_delay_s=900, min_on_s=600, min_off_s=300)

# --- pure decision functions ---------------------------------------------------------------------


def test_head_vote() -> None:
    assert head_vote(online=False, heat_required=True, age_s=1, stale_s=900) == "offline"
    assert head_vote(online=True, heat_required=True, age_s=1, stale_s=900) is True
    assert head_vote(online=True, heat_required=False, age_s=1, stale_s=900) is False
    assert head_vote(online=True, heat_required=None, age_s=1, stale_s=900) is None
    assert head_vote(online=True, heat_required=True, age_s=901, stale_s=900) is None
    assert head_vote(online=True, heat_required=True, age_s=None, stale_s=900) is None


def test_room_demand() -> None:
    assert room_demand([False, True]) is True
    assert room_demand([True, None]) is True  # one known call is enough
    assert room_demand([False, False]) is False
    assert room_demand([False, "offline"]) is False  # an offline head does not vote
    assert room_demand([False, None]) is None  # the unknown head might be calling
    assert room_demand(["offline", "offline"]) is None  # nobody votes: never "no demand"
    assert room_demand([]) is None


@pytest.mark.parametrize(
    ("rooms", "k", "expected"),
    [
        ([True, None], 1, True),
        ([False, None], 1, None),
        ([False, False], 1, False),
        ([], 1, False),
        ([True, None], 2, None),
        ([True, False], 2, False),
        ([True, True, None], 2, True),
        ([True, None, None], 2, None),
        ([None, False, False], 2, False),
    ],
)
def test_relay_demand_three_valued(rooms: list[bool | None], k: int, expected: bool | None) -> None:
    assert relay_demand(rooms, k) is expected


def test_step_decision_baseline_follows_demand() -> None:
    st = DeciderState()
    st = step_decision(st, False, 0, BASELINE_RULE)
    assert st.output is False
    st = step_decision(st, True, 10, BASELINE_RULE)
    assert st.output is True and st.switches == 1
    st = step_decision(st, None, 20, BASELINE_RULE)
    assert st.output is True  # unknown freezes, never switches
    st = step_decision(st, False, 30, BASELINE_RULE)
    assert st.output is False and st.switches == 2


def test_step_decision_hysteresis() -> None:
    st = step_decision(DeciderState(), False, 0, HYST)
    # A 100 s blip of demand does not switch (on_delay 120 s).
    st = step_decision(st, True, 400, HYST)
    st = step_decision(st, True, 500, HYST)
    assert st.output is False
    st = step_decision(st, False, 510, HYST)
    assert st.output is False and st.pending is None
    # Sustained demand switches once on_delay has passed.
    st = step_decision(st, True, 600, HYST)
    st = step_decision(st, True, 719, HYST)
    assert st.output is False
    st = step_decision(st, True, 720, HYST)
    assert st.output is True and st.since == 720
    # Demand stops: OFF only after off_delay (900 s), min_on (600 s) being shorter.
    st = step_decision(st, False, 800, HYST)
    st = step_decision(st, False, 1699, HYST)
    assert st.output is True
    st = step_decision(st, False, 1700, HYST)
    assert st.output is False and st.switches == 2


def test_step_decision_min_off_hold() -> None:
    rule = RelayRule("hold", min_off_s=300)
    st = step_decision(DeciderState(), True, 0, rule)
    st = step_decision(st, False, 10, rule)
    assert st.output is False
    st = step_decision(st, True, 100, rule)
    assert st.output is False  # held off for 300 s
    st = step_decision(st, True, 310, rule)
    assert st.output is True


def test_step_decision_unknown_drops_pending() -> None:
    st = step_decision(DeciderState(), False, 0, HYST)
    st = step_decision(st, True, 400, HYST)
    st = step_decision(st, None, 450, HYST)
    st = step_decision(st, True, 530, HYST)  # pending restarts at 530
    assert st.output is False
    st = step_decision(st, True, 650, HYST)
    assert st.output is True


def test_parse_rules() -> None:
    assert parse_rules(None) == DEFAULT_RULES
    assert [r.name for r in DEFAULT_RULES] == ["baseline", "min_rooms_2", "hysteresis"]
    rules = parse_rules('[{"name": "three", "min_rooms_calling": 3, "off_delay_s": 60}]')
    assert [r.name for r in rules] == ["baseline", "three"]
    assert rules[1].min_rooms_calling == 3 and rules[1].off_delay_s == 60.0
    for bad in (
        {"x": 1},
        [{"name": ""}],
        [{"name": "baseline"}],
        [{"name": "a"}, {"name": "a"}],
        [{"name": "a", "min_rooms_calling": 0}],
        [{"name": "a", "on_delay_s": -1}],
        [{"name": "a", "min_rooms_calling": True}],
    ):
        with pytest.raises(ValueError):
            parse_rules(bad)


# --- tracker over synthetic danfoss2mqtt messages ------------------------------------------------


def _desc(friendly: str, dev_id: str, category: str, **meta: Any) -> dict[str, Any]:
    return {
        "friendly_name": friendly,
        "ieee_address": f"0x{dev_id}",
        "definition": {"vendor": "Danfoss", "model": "014G2461"},
        "danfoss": {"dev_id": dev_id, "category": category, **meta},
    }


RELAY = _desc("Relay A", "relay01", "relay", home_id="h1")
LINKS = {
    "relay01": [
        {"room_id": "r1", "name": "Room One", "linked": True},
        {"room_id": "r2", "name": "Room-Two", "linked": True},
        {"room_id": "r3", "name": "Room Three", "linked": False},
    ]
}


def _shadow(
    *, with_room_ids: bool = True, rules: tuple[RelayRule, ...] = DEFAULT_RULES
) -> RelayShadow:
    sh = RelayShadow(rules=rules, input_stale_s=900, lag_tolerance_s=300, max_gap_s=300)

    def rid(room: str) -> dict[str, str]:
        return {"room_id": room, "home_id": "h1"} if with_room_ids else {"home_id": "h1"}

    devices = [
        RELAY,
        _desc("Head 1", "head01", "head", **rid("r1")),
        _desc("Head 2", "head02", "head", **rid("r2")),
        # Isolated head: in room r2 but in no schedule group.
        _desc("Head 3", "head03", "head", **rid("r2")),
        _desc("Head 4", "head04", "head", **rid("r3")),
    ]
    sh.ingest("bridge/state", "online", 0)
    sh.ingest("bridge/devices", json.dumps(devices), 0)
    groups = [
        {"group_id": "g1", "name": "room one", "home_id": "h1", "members": ["head01"]},
        {"group_id": "g2", "name": "Room Two", "home_id": "h1", "members": ["head02"]},
    ]
    sh.ingest("bridge/rooms", json.dumps(groups), 0)
    sh.ingest("bridge/relays", json.dumps(LINKS), 0)
    return sh


def _feed(sh: RelayShadow, now: float, relay_on: bool | None, calls: dict[str, bool]) -> None:
    if relay_on is not None:
        sh.ingest("Relay A", json.dumps({"state": "ON" if relay_on else "OFF"}), now)
    for name in ("Head 1", "Head 2", "Head 3", "Head 4"):
        sh.ingest(name, json.dumps({"heat_required": calls.get(name, False)}), now)


def test_relay_on_when_one_head_calls_including_isolated_head() -> None:
    sh = _shadow()
    _feed(sh, 0, True, {"Head 3": True})
    out = sh.evaluate(0, 1_000)
    relay = out["relays"]["relay01"]
    assert out["mode"] == "shadow" and out["writes"] == "none"
    assert relay["reported"] == "ON"
    assert relay["wanted"] == {"baseline": True, "min_rooms_2": False, "hysteresis": True}
    assert relay["agree"] is True and relay["unknown_reason"] is None
    two = next(r for r in relay["rooms"] if r["room_id"] == "r2")
    assert two["calling"] is True and two["resolved_by"] == "room_id"
    assert two["heads"] == 2 and two["heads_calling"] == 1
    unlinked = next(r for r in relay["rooms"] if r["room_id"] == "r3")
    assert "calling" not in unlinked  # an unlinked room never votes (Head 4 is ignored)


def test_unlinked_room_calling_does_not_switch() -> None:
    sh = _shadow()
    _feed(sh, 0, False, {"Head 4": True})
    relay = sh.evaluate(0, 1_000)["relays"]["relay01"]
    assert relay["wanted"]["baseline"] is False and relay["agree"] is True


def test_name_fallback_and_its_blind_spot() -> None:
    sh = _shadow(with_room_ids=False)
    _feed(sh, 0, True, {"Head 2": True})
    relay = sh.evaluate(0, 1_000)["relays"]["relay01"]
    two = next(r for r in relay["rooms"] if r["room_id"] == "r2")
    assert two["resolved_by"] == "name" and two["heads"] == 1  # "Room-Two" == "Room Two"
    assert relay["wanted"]["baseline"] is True
    # Without the bridge's room ids the isolated head is invisible: a disagreement shows it.
    _feed(sh, 60, True, {"Head 3": True})
    relay = sh.evaluate(60, 1_060)["relays"]["relay01"]
    assert relay["wanted"]["baseline"] is False and relay["agree"] is False


def test_ambiguous_or_unmatched_name_is_unknown() -> None:
    sh = _shadow(with_room_ids=False)
    groups = [
        {"group_id": "g1", "name": "Room One", "home_id": "h1", "members": ["head01"]},
        {"group_id": "g9", "name": "ROOM ONE", "home_id": "h1", "members": []},
    ]
    sh.ingest("bridge/rooms", json.dumps(groups), 0)
    _feed(sh, 0, False, {})
    relay = sh.evaluate(0, 1_000)["relays"]["relay01"]
    one = next(r for r in relay["rooms"] if r["room_id"] == "r1")
    assert one["calling"] is None and one["resolved_by"] is None
    assert relay["wanted"]["baseline"] is None
    assert relay["agree"] is None and relay["unknown_reason"] == rs.UNKNOWN_DEMAND


def test_known_call_wins_over_unknown_room() -> None:
    sh = _shadow()
    sh.ingest("Relay A", json.dumps({"state": "ON"}), 0)
    sh.ingest("Head 1", json.dumps({"heat_required": True}), 0)  # r2 heads never reported
    relay = sh.evaluate(0, 1_000)["relays"]["relay01"]
    assert relay["wanted"]["baseline"] is True  # k=1: one known calling room is enough
    assert relay["wanted"]["min_rooms_2"] is None  # k=2: r2 might call
    assert relay["agree"] is True


def test_stale_heads_and_offline_sources_are_unknown() -> None:
    sh = _shadow()
    _feed(sh, 0, False, {})
    sh.ingest("Relay A", json.dumps({"state": "OFF"}), 950)
    relay = sh.evaluate(950, 1_950)["relays"]["relay01"]
    assert relay["unknown_reason"] == rs.UNKNOWN_DEMAND and relay["agree"] is None

    _feed(sh, 1_000, False, {})
    sh.ingest("Relay A/availability", "offline", 1_000)
    assert sh.evaluate(1_000, 2_000)["relays"]["relay01"]["unknown_reason"] == (
        rs.UNKNOWN_RELAY_OFFLINE
    )
    sh.ingest("Relay A/availability", "online", 1_000)
    assert sh.evaluate(2_000, 3_000)["relays"]["relay01"]["unknown_reason"] == (
        rs.UNKNOWN_RELAY_STALE
    )
    _feed(sh, 2_100, False, {})
    sh.ingest("bridge/state", '{"state": "offline"}', 2_100)
    out = sh.evaluate(2_100, 3_100)
    assert out["source_online"] is False
    assert out["relays"]["relay01"]["unknown_reason"] == rs.UNKNOWN_SOURCE_OFFLINE
    assert out["relays"]["relay01"]["reported"] is None


def test_missing_heat_required_ages_instead_of_staying_fresh() -> None:
    sh = _shadow()
    _feed(sh, 0, True, {"Head 1": True})
    for t in (300, 600, 900, 1_200):
        sh.ingest("Relay A", json.dumps({"state": "ON"}), t)
        for name in ("Head 1", "Head 2", "Head 3"):  # polls that did not read DP 162
            sh.ingest(name, json.dumps({"local_temperature": 19.5}), t)
    relay = sh.evaluate(1_200, 2_200)["relays"]["relay01"]
    one = next(r for r in relay["rooms"] if r["room_id"] == "r1")
    assert one["calling"] is None and one["heads_unknown"] == 1
    assert relay["wanted"]["baseline"] is None and relay["unknown_reason"] == rs.UNKNOWN_DEMAND


def test_exact_room_without_heads_is_idle_and_resolution_is_per_home() -> None:
    sh = RelayShadow()
    devices = [
        RELAY,  # home h1
        _desc("Head 1", "head01", "head", room_id="r1", home_id="h1"),
        # A head of another home, whose room map is known: it must not switch h1 to exact.
        _desc("Head 9", "head09", "head", room_id="r9", home_id="h2"),
    ]
    sh.ingest("bridge/devices", json.dumps(devices), 0)
    sh.ingest("bridge/relays", json.dumps(LINKS), 0)
    sh.ingest("Relay A", json.dumps({"state": "OFF"}), 0)
    sh.ingest("Head 1", json.dumps({"heat_required": False}), 0)
    relay = sh.evaluate(0, 1_000)["relays"]["relay01"]
    two = next(r for r in relay["rooms"] if r["room_id"] == "r2")
    assert two["resolved_by"] == "room_id" and two["heads"] == 0 and two["calling"] is False
    assert relay["wanted"]["baseline"] is False and relay["agree"] is True

    # Home h1 without any room id: name matching, never the exact path of home h2.
    sh = RelayShadow()
    devices = [RELAY, _desc("Head 1", "head01", "head", home_id="h1"), devices[2]]
    sh.ingest("bridge/devices", json.dumps(devices), 0)
    sh.ingest("bridge/relays", json.dumps(LINKS), 0)
    relay = sh.evaluate(0, 1_000)["relays"]["relay01"]
    assert {r.get("resolved_by") for r in relay["rooms"] if r["linked"]} == {None}


def test_room_with_all_heads_offline_stays_unknown() -> None:
    sh = _shadow()
    _feed(sh, 0, False, {})
    sh.ingest("Head 1/availability", "offline", 0)
    relay = sh.evaluate(0, 1_000)["relays"]["relay01"]
    one = next(r for r in relay["rooms"] if r["room_id"] == "r1")
    assert one["calling"] is None and one["heads_offline"] == 1
    assert relay["wanted"]["baseline"] is None


def test_relay_never_reported_and_links_unknown() -> None:
    sh = RelayShadow()
    sh.ingest("bridge/devices", json.dumps([RELAY]), 0)
    relay = sh.evaluate(0, 1_000)["relays"]["relay01"]
    assert relay["unknown_reason"] == rs.UNKNOWN_LINKS
    sh.ingest("bridge/relays", json.dumps({"relay01": []}), 0)
    relay = sh.evaluate(10, 1_010)["relays"]["relay01"]
    assert relay["unknown_reason"] == rs.UNKNOWN_RELAY_STATE
    assert relay["wanted"]["baseline"] is False  # no linked room: never wanted


def test_agreement_lag_and_long_disagreement_accounting() -> None:
    sh = _shadow()
    t = 0.0

    def step(relay_on: bool, calls: dict[str, bool], dt: float = 60) -> dict[str, Any]:
        nonlocal t
        _feed(sh, t, relay_on, calls)
        out = sh.evaluate(t, 10_000 + t)
        t += dt
        return out

    for _ in range(5):  # 300 s agree OFF
        step(False, {})
    for _ in range(2):  # 120 s lag: head calls, cloud relay not yet ON
        step(False, {"Head 1": True})
    for _ in range(5):  # 300 s agree ON
        step(True, {"Head 1": True})
    for _ in range(10):  # 600 s long disagreement: relay ON, nobody calls
        step(True, {})
    out = step(False, {})
    stats = out["relays"]["relay01"]["stats"]
    assert stats["agree_s"] == 600
    assert stats["disagree_s"] == 720
    assert stats["lag_s"] == 120
    assert stats["episodes"] == 2 and stats["long_episodes"] == 1
    assert stats["agreement"] == round(600 / 1320, 4)
    assert stats["agreement_lag_tolerant"] == round(720 / 1320, 4)
    episode = stats["last_episodes"][0]
    assert episode["duration_s"] == 600
    assert (episode["baseline"], episode["reported"]) == ("OFF", "ON")
    assert stats["real_on_s"] == 900 and stats["real_switches"] == 2


def test_variant_savings() -> None:
    sh = _shadow()
    for i in range(10):  # one room calling, relay ON for 600 s
        _feed(sh, i * 60, True, {"Head 1": True})
        out = sh.evaluate(i * 60, 10_000 + i * 60)
    variants = out["relays"]["relay01"]["variants"]
    assert variants["baseline"]["saved_on_s"] == 0
    assert variants["min_rooms_2"]["known_s"] == 540
    assert variants["min_rooms_2"]["on_s"] == 0
    assert variants["min_rooms_2"]["saved_on_s"] == 540
    assert variants["min_rooms_2"]["saved_ratio"] == 1.0


def test_gap_is_not_credited() -> None:
    sh = _shadow()
    _feed(sh, 0, False, {})
    sh.evaluate(0, 1_000)
    _feed(sh, 1_000, False, {})
    stats = sh.evaluate(1_000, 2_000)["relays"]["relay01"]["stats"]
    assert stats["agree_s"] == 300 and stats["unknown_s"] == {"gap": 700}


def test_relay_shadow_module_has_no_write_path() -> None:
    """Structural: the module imports no client, writer, transport or set-command encoder."""
    tree = ast.parse(Path(rs.__file__).read_text(encoding="utf-8"))
    imported: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            imported |= {f"{node.module}.{a.name}" for a in node.names}
        elif isinstance(node, ast.Import):
            imported |= {a.name for a in node.names}
    assert not any(
        word in name
        for name in imported
        for word in ("client", "writes", "write_job", "mqtt", "encode", "bridge_daemon", "paho")
    ), imported
    # No call to anything named like a publisher or a writer, no ``/set`` topic.
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute):
            assert not node.attr.startswith(("publish", "subscribe", "write", "async_")), node.attr
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            assert not node.value.endswith("/set"), node.value


# --- coordinator wiring --------------------------------------------------------------------------


class FakeTransport:
    def __init__(self) -> None:
        self.published: list[tuple[str, str, bool]] = []
        self.subs: list[tuple[str, Any]] = []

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


class _Clock:
    def __init__(self) -> None:
        self.t = 0.0

    def __call__(self) -> float:
        return self.t


def _coordinator(**kw: Any) -> tuple[FakeTransport, RoomCoordinator, _Clock]:
    tx, clock = FakeTransport(), _Clock()
    coord = RoomCoordinator(tx, RoomStore(), tick_interval_s=0, monotonic_fn=clock, **kw)
    return tx, coord, clock


def _feed_bridge(tx: FakeTransport, relay_on: bool, calls: dict[str, bool]) -> None:
    devices = [
        RELAY,
        _desc("Head 1", "head01", "head", room_id="r1", home_id="h1"),
        _desc("Head 2", "head02", "head", room_id="r2", home_id="h1"),
    ]
    tx.inject("danfoss2mqtt/bridge/state", "online")
    tx.inject("danfoss2mqtt/bridge/devices", devices)
    tx.inject("danfoss2mqtt/bridge/relays", LINKS)
    tx.inject("danfoss2mqtt/Relay A", {"state": "ON" if relay_on else "OFF", "relay_on": relay_on})
    tx.inject("danfoss2mqtt/Relay A/availability", "online")
    for name in ("Head 1", "Head 2"):
        tx.inject(f"danfoss2mqtt/{name}", {"heat_required": calls.get(name, False)})


def test_coordinator_shadow_on_by_default_and_publishes_only_its_topic(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _boom(*_a: Any, **_k: Any) -> None:
        raise AssertionError("the relay shadow must never reach a write path")

    def _no_writes(_self: Any, writes: Any) -> None:
        assert not list(writes), "the relay shadow must never produce a head or relay write"

    for name in ("_publish_payload", "_publish_set", "_spawn_job"):
        monkeypatch.setattr(RoomCoordinator, name, _boom)
    monkeypatch.setattr(RoomCoordinator, "_publish_writes", _no_writes)
    monkeypatch.setattr(rc, "encode_z2m_set_command", _boom)

    tx, coord, clock = _coordinator()
    coord.start()
    assert "danfoss2mqtt/#" in {s for s, _ in tx.subs}
    tx.published.clear()

    for i, (relay_on, calls) in enumerate(
        [(False, {}), (True, {"Head 1": True}), (True, {}), (False, {"Head 2": True})]
    ):
        clock.t = i * 60.0
        _feed_bridge(tx, relay_on, calls)
        coord.tick(now=clock.t)

    topics = {t for t, _p, _r in tx.published}
    assert "danfoss-rooms/bridge/relay_shadow" in topics
    for topic in topics:
        assert topic.startswith("danfoss-rooms/bridge/"), topic
        assert not topic.endswith("/set"), topic
    # The cloud heads and relay never enter the coordinator's own (writable) fleet.
    assert coord._fleet == {}
    payload = json.loads(tx.last("danfoss-rooms/bridge/relay_shadow") or "{}")
    relay = payload["relays"]["relay01"]
    assert relay["reported"] == "OFF" and relay["wanted"]["baseline"] is True
    assert relay["agree"] is False
    assert all(r for _t, _p, r in tx.published if _t.endswith("relay_shadow"))  # retained


def test_coordinator_shadow_publish_throttle() -> None:
    tx, coord, clock = _coordinator(relay_shadow_publish_interval_s=60)
    coord.start()
    _feed_bridge(tx, False, {})
    coord.tick(now=0)

    def count() -> int:
        return sum(1 for t, _p, _r in tx.published if t.endswith("bridge/relay_shadow"))

    first = count()
    coord.tick(now=15)
    assert count() == first  # nothing changed, interval not reached
    _feed_bridge(tx, True, {"Head 1": True})
    coord.tick(now=30)
    assert count() == first + 1  # a decision changed: published at once
    coord.tick(now=95)
    assert count() == first + 2  # interval reached


def test_coordinator_shadow_can_be_turned_off() -> None:
    tx, coord, _clock = _coordinator(relay_shadow=False)
    coord.start()
    _feed_bridge(tx, True, {"Head 1": True})
    coord.tick(now=0)
    assert "danfoss2mqtt/#" not in {s for s, _ in tx.subs}
    assert tx.last("danfoss-rooms/bridge/relay_shadow") is None


def test_coordinator_shadow_source_must_differ_from_base() -> None:
    with pytest.raises(ValueError):
        RoomCoordinator(FakeTransport(), RoomStore(), relay_shadow_source="danfoss-rooms")


def test_coordinator_shadow_sharing_the_source_prefix() -> None:
    tx, coord, _clock = _coordinator(source_prefix="danfoss2mqtt")
    coord.start()
    assert [s for s, _ in tx.subs].count("danfoss2mqtt/#") == 1
    _feed_bridge(tx, True, {"Head 1": True})
    coord.tick(now=0)
    payload = json.loads(tx.last("danfoss-rooms/bridge/relay_shadow") or "{}")
    assert payload["relays"]["relay01"]["agree"] is True


def _args(**kw: Any) -> Namespace:
    return Namespace(options=None, **kw)


def test_config_defaults_and_options(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    for key in ("DANFOSS_RELAY_SHADOW", "DANFOSS_RELAY_SHADOW_VARIANTS"):
        monkeypatch.delenv(key, raising=False)
    cfg = load_coordinator_config(_args())
    assert cfg.relay_shadow is True
    assert cfg.relay_shadow_source == "danfoss2mqtt"
    assert cfg.relay_shadow_variants == DEFAULT_RULES

    opts = tmp_path / "options.json"
    opts.write_text(
        json.dumps(
            {
                "relay_shadow": False,
                "relay_shadow_variants": [{"name": "three", "min_rooms_calling": 3}],
            }
        ),
        encoding="utf-8",
    )
    cfg = load_coordinator_config(_args(), options_path=opts)
    assert cfg.relay_shadow is False
    assert [r.name for r in cfg.relay_shadow_variants] == ["baseline", "three"]

    monkeypatch.setenv("DANFOSS_RELAY_SHADOW", "false")
    assert load_coordinator_config(_args()).relay_shadow is False
    assert rc.build_arg_parser().parse_args(["--no-relay-shadow"]).relay_shadow is False
    assert rc.build_arg_parser().parse_args([]).relay_shadow is None


# --- danfoss2mqtt: the head's Tuya room on bridge/devices ---------------------------------------


def test_bridge_publishes_head_room_id() -> None:
    published: dict[str, str] = {}

    class _Mem:
        def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
            published[topic] = payload

        def subscribe(self, topic: str, callback: Any) -> None:
            pass

    head = DanfossDevice(id="head01", name="Head 1", category="head", online=True)
    daemon = StandaloneDanfoss2MqttDaemon(_Mem())  # type: ignore[arg-type]
    daemon.publish_fleet([head], device_rooms={"head01": "r1"})
    devs = json.loads(published["danfoss2mqtt/bridge/devices"])
    assert devs[0]["danfoss"]["room_id"] == "r1"
    # An empty map (a failed read) keeps the last known one.
    daemon.publish_fleet([head], device_rooms={})
    devs = json.loads(published["danfoss2mqtt/bridge/devices"])
    assert devs[0]["danfoss"]["room_id"] == "r1"
