"""Tests for the regulation descriptor (``descriptor.py``) and its publication by the daemon.

The document is validated against a **frozen copy** of the reference schema (``tests/fixtures``,
provenance in ``PROVENANCE.md``), and every read pointer is resolved against **what the real daemon
publishes** on a fake transport — not a hand-written payload. Each announced write is checked to
carry the key the Z2M codec builds. No network, no cloud, no write to a head.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

import pytest

from pydanfoss_cloud import descriptor as desc
from pydanfoss_cloud.bridge_daemon import StandaloneDanfoss2MqttDaemon
from pydanfoss_cloud.decode import decode_device
from pydanfoss_cloud.head_settings import HeadSettingsGate
from pydanfoss_cloud.rooms import Room, RoomState, aggregate_room
from pydanfoss_cloud.z2m_contract import encode_z2m_set_command

jsonschema = pytest.importorskip("jsonschema")

FIXTURES = Path(__file__).parent / "fixtures"
SCHEMA_PATH = FIXTURES / "regulation-descriptor.schema.json"
# Provenance: weishaupt2mqtt 84c8fcb (tour 4), regulation-descriptor.schema.json (PROVENANCE.md).
SCHEMA_SHA256 = "85c5965d3786bf2cb3ffa4ae8fb301c27d19fae749ca6830645949ab4e610f26"

BASE = "danfoss2mqtt"
MISSING = object()


# --- Fakes -------------------------------------------------------------------------------------


class _MemTransport:
    """Records retained publishes; last payload per topic wins (as a broker's retained value)."""

    def __init__(self) -> None:
        self.published: list[tuple[str, str, bool]] = []

    def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
        self.published.append((topic, payload, retain))

    def subscribe(self, topic: str, callback: Any) -> None:  # pragma: no cover - unused here
        pass

    def latest(self) -> dict[str, str]:
        out: dict[str, str] = {}
        for topic, payload, _retain in self.published:
            out[topic] = payload
        return out


def _raw_head(
    dev_id: str, name: str, *, max_tenths: int = 280, fault_dp: bool = True, fault_value: int = 0
) -> dict[str, Any]:
    """A raw ``device.list`` head with every DP the descriptor points at set."""
    dps: dict[str, Any] = {
        "24": 205,  # local_temperature 20.5 °C
        "171": 2100,  # active setpoint 21.0 °C (centi)
        "170": 45,  # valve opening %
        "3": "Heat",  # work_state -> running_state heat
        "34": 90,  # battery %
        "25": True,  # window_open
        "116": True,  # window detection
        "30": False,  # child lock -> unlock
        "18": max_tenths,  # upper bound (tenths)
        "27": 50,  # lower bound 5.0 °C
        "162": True,  # heat required
        "149": False,  # mounting mode
        "172": 1,  # programming mode: schedule active, no preheat
        "2": "at_home",  # mode
        "118": 210,  # comfort 21.0
        "119": 180,  # setback 18.0
    }
    if fault_dp:
        dps["45"] = fault_value
    return {
        "devId": dev_id,
        "name": name,
        "category": "wk",
        "productId": "03wvrwpv",
        "nodeId": dev_id.replace("dev_", "node_"),
        "meshId": "gw_1",
        "moduleMap": {"zigbee": {"isOnline": True}},
        "dps": dps,
    }


def _raw_sensor(dev_id: str, name: str) -> dict[str, Any]:
    return {
        "devId": dev_id,
        "name": name,
        "category": "wsdcg",
        "productId": "mxzo5rhf",
        "nodeId": "node_s",
        "meshId": "gw_1",
        "moduleMap": {"zigbee": {"isOnline": True}},
        "dps": {"1": 175, "2": 561, "4": 79},  # 17.5 °C, 56.1 %, 79 %
    }


def _fleet(
    *, gate: HeadSettingsGate | None = None, grouped: bool = True
) -> tuple[_MemTransport, dict[str, str]]:
    """Publish a two-head room (+ sensor) through the real daemon; return the transport and the
    latest retained payload per topic. ``grouped=False`` leaves the heads out of any room."""
    h1 = decode_device(_raw_head("dev_a", "Head A", max_tenths=280))
    h2 = decode_device(_raw_head("dev_b", "Head B", max_tenths=260))
    sensor = decode_device(_raw_sensor("dev_s", "Sensor"))
    devices = [h1, h2, sensor]
    rooms: list[RoomState] = []
    if grouped:
        room = Room(
            group_id="7001",
            name="Room One",
            pid="03wvrwpv",
            home_gid="home_1",
            members=("dev_a", "dev_b"),
        )
        state = aggregate_room(room, [h1, h2])
        state.sensor = "dev_s"
        rooms = [state]
    transport = _MemTransport()
    daemon = StandaloneDanfoss2MqttDaemon(transport, base_topic=BASE)  # type: ignore[arg-type]
    if gate is not None:
        daemon.head_settings_gate = gate
    daemon.publish_fleet(devices, rooms=rooms if grouped else [])
    return transport, transport.latest()


def _descriptor(latest: dict[str, str]) -> dict[str, Any]:
    return json.loads(latest[f"{BASE}/{desc.DESCRIPTOR_TOPIC}"])


def _resolve(payload: Any, ptr: str) -> Any:
    """RFC-6901 resolution; MISSING when the pointer leads nowhere."""
    if ptr == "":
        return payload
    cur = payload
    for token in ptr.lstrip("/").split("/"):
        key = token.replace("~1", "/").replace("~0", "~")
        if isinstance(cur, dict) and key in cur:
            cur = cur[key]
        else:
            return MISSING
    return cur


# --- Schema + the sketch's static rules --------------------------------------------------------


def test_frozen_schema_sha256() -> None:
    """The frozen copy must not drift from the reference (provenance in PROVENANCE.md)."""
    digest = hashlib.sha256(SCHEMA_PATH.read_bytes()).hexdigest()
    assert digest == SCHEMA_SHA256


def test_descriptor_validates_reference_schema() -> None:
    _, latest = _fleet()
    schema = json.loads(SCHEMA_PATH.read_text())
    jsonschema.Draft202012Validator(schema).validate(_descriptor(latest))


def test_references_resolve_and_ids_unique() -> None:
    """Level-1 references: everything a regulation, a parameter, a write or a fault block names
    leads somewhere, and no identifier is used twice."""
    _, latest = _fleet()
    doc = _descriptor(latest)
    device_ids = [d["id"] for d in doc["devices"]]
    reg_ids = [r["id"] for r in doc["regulations"]]
    param_keys = list(doc["parameters"])
    fault_ids = [f["id"] for f in doc.get("faults", [])]
    group_ids = {g["id"] for g in doc["groups"]}
    for ids in (device_ids, reg_ids, fault_ids):
        assert len(ids) == len(set(ids)), ids
    devices, regs, params = set(device_ids), set(reg_ids), set(param_keys)

    def point_param(ref: Any) -> str | None:
        # A tour-4 point is a parameter key or {"parameter", "field"}.
        return ref["parameter"] if isinstance(ref, dict) else ref

    for reg in doc["regulations"]:
        assert reg["device"] in devices
        for role in ("setpoint", "setpoint_setting", "measured"):
            ref = reg["loop"].get(role)
            assert ref is None or point_param(ref) in params, (role, ref)
        for act in reg["loop"]["actuators"]:
            assert act["role"] in ("open", "close", "pump", "modulation")
            assert act["parameter"] in params, act
        for ref in reg["watch"]:
            assert point_param(ref) in params, ref
        for ref in reg["parameters"]:
            assert ref in params, ref
        for fid in reg["faults"]:
            assert fid in set(fault_ids), fid
    for key, p in doc["parameters"].items():
        assert p["device"] in devices, key
        assert "regulation" not in p or p["regulation"] in regs, key
        assert p["group"] in group_ids, key
        if "write" in p and p["write"].get("scope") == "siblings":
            for sib in p["write"]["siblings"]:
                assert sib in regs, sib
    for f in doc.get("faults", []):
        assert f["device"] in devices
        assert f["catalogue_ref"] in doc["fault_catalogues"]


def test_no_indexed_pointers() -> None:
    """A pointer token is never a bare array index (rooms/devices are keyed, never indexed)."""
    _, latest = _fleet()
    doc = _descriptor(latest)
    ptrs: list[str] = []
    for p in doc["parameters"].values():
        ptrs.append(p["read"]["key"])
        if "write" in p:
            ptrs.append(p["write"]["key"])
    for f in doc.get("faults", []):
        if "active" in f:
            ptrs.append(f["active"]["key"])
    for ptr in ptrs:
        for token in ptr.lstrip("/").split("/"):
            assert not token.isdigit(), f"indexed pointer token in {ptr!r}"


# --- The read bindings against what the real daemon publishes ----------------------------------


def test_every_read_pointer_resolves_in_published_state() -> None:
    _, latest = _fleet()
    doc = _descriptor(latest)
    for key, p in doc["parameters"].items():
        topic = p["read"]["topic"]
        assert topic in latest, f"{key}: topic {topic} not published"
        payload = json.loads(latest[topic])
        value = _resolve(payload, p["read"]["key"])
        assert value is not MISSING, f"{key}: pointer {p['read']['key']} leads nowhere in {topic}"


def test_rooms_by_id_published_and_keyed() -> None:
    _, latest = _fleet()
    rbi = json.loads(latest[f"{BASE}/{desc.ROOMS_BY_ID_TOPIC}"])
    assert desc.ROOM_ID_PREFIX == "room-"  # decision D5 (2026-12-02): the prefix is kept
    assert set(rbi) == {"room-7001"}
    assert rbi["room-7001"]["temperature"] is not None


def test_bridge_rooms_unchanged() -> None:
    """Step 2 is additive: the ``bridge/rooms`` array keeps its shape and keys for the companion."""
    _, latest = _fleet()
    rooms = json.loads(latest[f"{BASE}/bridge/rooms"])
    assert isinstance(rooms, list) and len(rooms) == 1
    entry = rooms[0]
    assert set(entry) == {
        "group_id",
        "name",
        "pid",
        "home_id",
        "members",
        "head_count",
        "online",
        "temperature",
        "setpoint",
        "setpoints",
        "mode",
        "heating",
        "preheating",
        "sensor",
    }
    assert entry["group_id"] == "7001"  # the array stays keyed as before, no prefix


# --- The write bindings against the codec ------------------------------------------------------


def _codec_key(leaf: str) -> dict[str, Any]:
    """The ``/set`` object the Z2M codec builds for this descriptor write key."""
    calls = {
        "occupied_heating_setpoint": dict(setpoint=20.0),
        "max_heat_setpoint_limit": dict(max_setpoint=25.0),
        "min_heat_setpoint_limit": dict(min_setpoint=10.0),
        "keypad_lockout": dict(child_lock=True),
        "window_open_feature": dict(window_detection=True),
    }
    return encode_z2m_set_command(**calls[leaf])


def test_every_announced_write_matches_the_codec() -> None:
    _, latest = _fleet()
    doc = _descriptor(latest)
    seen = set()
    for p in doc["parameters"].values():
        if "write" not in p:
            continue
        leaf = p["write"]["key"].lstrip("/")
        built = _codec_key(leaf)
        assert list(built) == [leaf], (leaf, built)  # the codec builds exactly this key
        seen.add(leaf)
    assert "occupied_heating_setpoint" in seen


def test_setpoint_open_and_scoped_to_room() -> None:
    _, latest = _fleet()
    doc = _descriptor(latest)
    sp = doc["parameters"]["dev_a/occupied_heating_setpoint"]
    assert sp["write_state"] == "open"
    w = sp["write"]
    assert w["mqtt_level"] == "user" and w["risk"] == "comfort"
    assert w["target"] == "room-7001"
    assert w["scope"] == "siblings" and w["siblings"] == ["dev_b"]
    assert "linked_bounds" not in w  # level 1: the bridge does not hold the head's own bounds yet
    assert "switches" not in w  # level 1: the per-head "writable now" boolean is step 5


def test_access_level_rule() -> None:
    """Decision D4 (2026-12-02): the setpoint and the program of a head are for the user, every
    other write is for the installer — a write kind nobody listed is installer-level."""
    assert set(desc.USER_LEVEL_WRITES) == {"setpoint", "program"}
    assert desc.access_level("setpoint") == "user"
    assert desc.access_level("program") == "user"
    for other in ("setting", "setting_min", "none_closed", "", "added-later"):
        assert desc.access_level(other) == "installer", other
    # Every write route of the per-model table is one the rule was written for.
    assert {s.writable for s in desc.HEAD_PARAMS} == {
        "",
        "setpoint",
        "setting",
        "setting_min",
        "none_closed",
    }


@pytest.mark.parametrize("grouped", [True, False])
def test_announced_write_levels(grouped: bool) -> None:
    """In the published document: ``user`` on the active setpoint alone, ``installer`` on every
    other announced write (gate open, so every binding the bridge has is there)."""
    _, latest = _fleet(gate=HeadSettingsGate(enabled=True), grouped=grouped)
    doc = _descriptor(latest)
    levels = {k: p["write"]["mqtt_level"] for k, p in doc["parameters"].items() if "write" in p}
    leaves = {k.split("/", 1)[1] for k in levels}
    expected = {
        "occupied_heating_setpoint",
        "max_heat_setpoint_limit",
        "keypad_lockout",
        "window_open_feature",
    }
    if not grouped:
        expected.add("min_heat_setpoint_limit")  # no group route: a binding on an isolated head
    assert leaves == expected
    for key, level in levels.items():
        leaf = key.split("/", 1)[1]
        assert level == ("user" if leaf == "occupied_heating_setpoint" else "installer"), key


def test_level1_restraint_no_limit_no_programs() -> None:
    _, latest = _fleet()
    doc = _descriptor(latest)
    assert "write_limit" not in doc["bridge"]
    assert "write_switches" not in doc["bridge"]
    assert doc["bridge"]["access_levels"] == "advisory"
    assert "programs" not in doc
    for reg in doc["regulations"]:
        assert reg["programs"] == []


def test_settings_closed_here_by_default_gate() -> None:
    """Gate closed by default: the settings keep their binding but are not open."""
    _, latest = _fleet()  # default gate (closed)
    doc = _descriptor(latest)
    for leaf in ("max_heat_setpoint_limit", "keypad_lockout", "window_open_feature"):
        p = doc["parameters"][f"dev_a/{leaf}"]
        assert p["write_state"] == "closed_here", leaf
        assert "write" in p  # closed_here keeps the binding the write would take
    # comfort/setback: closed here, no write block (the bridge has no command to write them alone).
    for leaf in ("comfort_setpoint", "setback_setpoint"):
        p = doc["parameters"][f"dev_a/{leaf}"]
        assert p["write_state"] == "closed_here" and "write" not in p
    # lower bound on a grouped head: no group route -> unproven, no write block.
    low = doc["parameters"]["dev_a/min_heat_setpoint_limit"]
    assert low["write_state"] == "unproven" and "write" not in low


def test_settings_open_when_gate_open() -> None:
    _, latest = _fleet(gate=HeadSettingsGate(enabled=True))
    doc = _descriptor(latest)
    for leaf in ("max_heat_setpoint_limit", "keypad_lockout", "window_open_feature"):
        assert doc["parameters"][f"dev_a/{leaf}"]["write_state"] == "open", leaf


def test_cadence_is_the_poll_period() -> None:
    transport = _MemTransport()
    daemon = StandaloneDanfoss2MqttDaemon(transport, base_topic=BASE)  # type: ignore[arg-type]
    daemon.poll_interval = 45
    h = decode_device(_raw_head("dev_a", "Head A"))
    room = Room(group_id="7001", name="R", pid="03wvrwpv", home_gid="h", members=("dev_a",))
    daemon.publish_fleet([h], rooms=[aggregate_room(room, [h])])
    doc = json.loads(transport.latest()[f"{BASE}/{desc.DESCRIPTOR_TOPIC}"])
    assert doc["regulations"][0]["cadence_s"] == 45


# --- Faults: the [] / absent / active cases ----------------------------------------------------


def test_faults_empty_list_when_dp_present_no_fault() -> None:
    """DP 45 read as 0 -> an explicit empty list (no fault), not an omitted key (unknown)."""
    h = decode_device(_raw_head("dev_a", "Head A", fault_dp=True, fault_value=0))
    state = json.loads(_publish_one(h))
    assert state["danfoss"]["faults"] == []


def test_faults_key_absent_when_no_fault_dp() -> None:
    """Neither DP 45 nor 184 present -> the key is omitted (the pointer reads "unknown")."""
    h = decode_device(_raw_head("dev_a", "Head A", fault_dp=False))
    state = json.loads(_publish_one(h))
    assert "faults" not in state.get("danfoss", {})


def test_faults_active_list_carries_catalogue_code() -> None:
    h = decode_device(_raw_head("dev_a", "Head A", fault_dp=True, fault_value=1 << 13))  # E14
    state = json.loads(_publish_one(h))
    codes = {f["code"] for f in state["danfoss"]["faults"]}
    assert "E14" in codes
    # The catalogue the descriptor ships names that code.
    _, latest = _fleet()
    doc = _descriptor(latest)
    assert "E14" in {e["code"] for e in doc["fault_catalogues"]["014G2461"]}


def test_tour4_forms_actuators_and_vendor_codes() -> None:
    """Fourth round: loop.actuators (list of role entries), vendor_codes (list); the singular
    loop.actuator / vendor_code are gone (the schema refuses them)."""
    _, latest = _fleet()
    doc = _descriptor(latest)
    reg = next(r for r in doc["regulations"] if r["id"] == "dev_a")
    assert reg["loop"]["actuators"] == [
        {"role": "modulation", "parameter": "dev_a/pi_heating_demand"}
    ]
    assert "actuator" not in reg["loop"]
    sp = doc["parameters"]["dev_a/occupied_heating_setpoint"]
    assert sp["vendor_codes"] == [{"code": "OccupiedSetpoint", "source": desc.VENDOR_CODE_SOURCE}]
    assert "vendor_code" not in sp
    # No known code -> an empty list, never the old null.
    assert doc["parameters"]["dev_a/mounted_mode_active"]["vendor_codes"] == []


def _publish_one(head: Any) -> str:
    """Publish a single isolated head and return its state payload."""
    transport = _MemTransport()
    daemon = StandaloneDanfoss2MqttDaemon(transport, base_topic=BASE)  # type: ignore[arg-type]
    daemon.publish_fleet([head], rooms=[])
    friendly = daemon._friendly_of[head.id]
    return transport.latest()[f"{BASE}/{friendly}"]


# --- Structure-change dedup + info -------------------------------------------------------------


def test_descriptor_republished_only_on_structure_change() -> None:
    transport = _MemTransport()
    daemon = StandaloneDanfoss2MqttDaemon(transport, base_topic=BASE)  # type: ignore[arg-type]
    h = decode_device(_raw_head("dev_a", "Head A"))
    room = Room(group_id="7001", name="R", pid="03wvrwpv", home_gid="h", members=("dev_a",))
    rooms = [aggregate_room(room, [h])]
    daemon.publish_fleet([h], rooms=rooms)
    daemon.publish_fleet([h], rooms=rooms)  # identical structure
    topic = f"{BASE}/{desc.DESCRIPTOR_TOPIC}"
    count = sum(1 for t, _p, _r in transport.published if t == topic)
    assert count == 1, "an unchanged structure must not republish the descriptor"


def test_bridge_info_counts() -> None:
    _, latest = _fleet()
    info = json.loads(latest[f"{BASE}/{desc.INFO_TOPIC}"])
    assert info["bridge"]["name"] == "danfoss2mqtt"
    assert info["devices"] == {"heads": 2, "sensors": 1, "relays": 0, "rooms": 1}
