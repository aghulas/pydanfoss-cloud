"""Firmware tracking (B1-B6 of docs/firmware-tracking.md in ha-danfoss-ally), synthetic payloads.

Every id and name here is synthetic. The shapes are those read on real hardware on 2026-12-21
(gateway modules, sub.list ``verSw``, the heads' "Product Version" entry, the -75 RSSI placeholder,
the message center's ``MSG_CENTER_UPGRADE_INFO_INFORM_CLIENT_V3_3`` home message).
"""

from __future__ import annotations

import asyncio
import json
import stat
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from pydanfoss_cloud import firmware
from pydanfoss_cloud.bridge_daemon import (
    BridgeConfig,
    StandaloneDanfoss2MqttDaemon,
    async_run_bridge,
    build_arg_parser,
    load_bridge_config,
)
from pydanfoss_cloud.decode import DanfossDevice
from pydanfoss_cloud.firmware import (
    FIRMWARE_FILE,
    FirmwareTracker,
    GatewayRead,
    async_firmware_pass,
    async_run_firmware,
    is_firmware_message,
    is_product_version,
    module_key,
    parse_modules,
    parse_sub_versions,
    updates_pending,
)
from pydanfoss_cloud.messages import parse_messages
from pydanfoss_cloud.z2m_contract import decode_z2m_descriptor, encode_z2m_descriptor

GW1 = "gw-synth-01"
GW2 = "gw-synth-02"
HEAD1 = "head-synth-01"
HEAD2 = "head-synth-02"
SENSOR1 = "sensor-synth-01"

T0 = 1_797_000_000.0  # synthetic epoch seconds

MODULES_OLD = [
    {"typeDesc": "Main Module", "currentVersion": "5.28.7", "upgradeStatus": 0, "type": 0},
    {"typeDesc": "ZigBee Module", "currentVersion": "1.0.9", "upgradeStatus": 0, "type": 3},
]
MODULES_NEW = [
    {"typeDesc": "Main Module", "currentVersion": "5.28.10", "upgradeStatus": 0, "type": 0},
    {"typeDesc": "ZigBee Module", "currentVersion": "1.0.9", "upgradeStatus": 0, "type": 3},
]
PRODUCT_VERSION = {"typeDesc": "Product Version", "currentVersion": "1.0.0", "upgradeStatus": 0}
RSSI_PLACEHOLDER = {"supported": False, "value": -75}


def _sub(dev_id: str, ver: str | None, **extra: Any) -> dict[str, Any]:
    zigbee: dict[str, Any] = {"isOnline": True}
    if ver is not None:
        zigbee["verSw"] = ver
    return {"devId": dev_id, "name": f"name {dev_id}", "moduleMap": {"zigbee": zigbee}, **extra}


def _msg(
    idstr: str,
    when: float,
    src: str | None,
    *,
    code: str = "MSG_CENTER_UPGRADE_INFO_INFORM_CLIENT_V3_3",
    msg_type: int = -1,
    content: str = 'Your "Gateway" Main Module update is completed.',
) -> dict[str, Any]:
    return {
        "idStr": idstr,
        "time": int(when),
        "msgType": msg_type,
        "msgCode": code,
        "msgContent": content,
        "msgSrcId": src,
    }


class _Clock:
    def __init__(self, now: float = T0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def _gateway(dev_id: str = GW1, name: str = "Gateway 1", online: bool = True) -> DanfossDevice:
    return DanfossDevice(id=dev_id, name=name, category="gateway", online=online)


def _head(dev_id: str = HEAD1, name: str = "Room 1", mesh: str = GW1) -> DanfossDevice:
    return DanfossDevice(
        id=dev_id,
        name=name,
        category="head",
        product_id="03wvrwpv",
        node_id=f"node-{dev_id}",
        mesh_id=mesh,
        online=True,
        temperature=20.0,
        setpoint=21.0,
    )


# --- parsers ----------------------------------------------------------------------------------


def test_module_key_from_description_then_type() -> None:
    assert module_key({"typeDesc": "Main Module"}) == "main"
    assert module_key({"typeDesc": "ZigBee Module"}) == "zigbee"
    assert module_key({"typeDesc": "Bluetooth Module"}) == "bluetooth_module"
    assert module_key({"type": 0}) == "main"
    assert module_key({"type": 3}) == "zigbee"
    assert module_key({"type": 9}) is None
    assert module_key("junk") is None


def test_parse_modules_versions_and_pending() -> None:
    versions, pending = parse_modules(MODULES_OLD)
    assert versions == {"main": "5.28.7", "zigbee": "1.0.9"}
    assert pending is False
    # Only 0 has been seen: any other status counts as pending (plan §5).
    _, pending = parse_modules([{**MODULES_OLD[0], "upgradeStatus": 2}])
    assert pending is True
    # No status at all: unknown, never a claim.
    versions, pending = parse_modules([{"typeDesc": "Main Module", "currentVersion": "5.28.7"}])
    assert versions == {"main": "5.28.7"} and pending is None
    assert parse_modules(None) == ({}, None)


def test_product_version_is_not_an_update() -> None:
    # The heads' permanent "Product Version 1.0.0" entry is the current version.
    assert is_product_version(PRODUCT_VERSION)
    assert updates_pending([PRODUCT_VERSION]) is False
    assert updates_pending([]) is False
    # Any other shape stays an update: a real update must never be hidden.
    real = {"typeDesc": "ZigBee Module", "version": "0.2.3", "upgradeStatus": 1}
    assert not is_product_version(real)
    assert updates_pending([PRODUCT_VERSION, real]) is True
    odd = {"typeDesc": "Main Module", "currentVersion": "5.28.10", "upgradeStatus": 0, "url": "x"}
    assert updates_pending([odd]) is True
    assert updates_pending({"unexpected": True}) is None


def test_parse_sub_versions_drops_missing_and_placeholders() -> None:
    raw = [
        _sub(HEAD1, "0.2.2", rssi=RSSI_PLACEHOLDER),
        _sub(HEAD2, None),
        _sub(SENSOR1, "1.0.6"),
        {"name": "no id", "moduleMap": {"zigbee": {"verSw": "9.9.9"}}},
        "junk",
    ]
    out = parse_sub_versions(raw)
    assert out == {HEAD1: "0.2.2", SENSOR1: "1.0.6"}
    assert "-75" not in json.dumps(out)


def test_firmware_message_filter() -> None:
    msgs = parse_messages(
        [
            _msg("1", T0, GW1),
            _msg("2", T0, HEAD1, code="SMART_MSG_V3", msg_type=4, content="Low Battery"),
            _msg("3", T0, None, code="LOGIN_MSG_CENTER", msg_type=0, content="new login"),
            _msg("4", T0, HEAD1, code="ADD_SUB_DEVICE_FOR_LOCATION_MSG_V2", content="added"),
        ]
    )
    assert [m.message_id for m in msgs if is_firmware_message(m)] == ["1"]


# --- tracker: memory, events, dating ------------------------------------------------------------


def _read(modules: list[dict], subs: list[dict], updates: Any = ()) -> GatewayRead:
    versions, mod_pending = parse_modules(modules)
    return GatewayRead(
        modules=versions,
        modules_pending=mod_pending,
        updates_pending=updates_pending(list(updates)),
        sub_versions=parse_sub_versions(subs),
    )


def test_first_sighting_seeds_without_event_then_one_event_per_change() -> None:
    clock = _Clock()
    tracker = FirmwareTracker(clock=clock)
    names = {GW1: "Gateway 1", HEAD1: "Room 1"}
    assert tracker.apply_gateway(GW1, _read(MODULES_OLD, [_sub(HEAD1, "0.2.2")]), names) == []
    assert tracker.software_build_id(HEAD1) == "0.2.2"

    clock.now = T0 + 3600
    events = tracker.apply_gateway(GW1, _read(MODULES_NEW, [_sub(HEAD1, "0.2.2")]), names)
    assert events == [
        {
            "type": "firmware_changed",
            "device": GW1,
            "name": "Gateway 1",
            "module": "main",
            "from": "5.28.7",
            "to": "5.28.10",
            "at": datetime.fromtimestamp(T0 + 3600).astimezone().isoformat(timespec="seconds"),
            "source": "poll",
        }
    ]
    assert tracker.last_change[GW1]["to"] == "5.28.10"
    # Same versions again: nothing.
    clock.now = T0 + 7200
    assert tracker.apply_gateway(GW1, _read(MODULES_NEW, [_sub(HEAD1, "0.2.2")]), names) == []


def test_sub_device_change_and_missing_sub_device_keeps_its_version() -> None:
    clock = _Clock()
    tracker = FirmwareTracker(clock=clock)
    tracker.apply_gateway(GW1, _read(MODULES_OLD, [_sub(HEAD1, "0.2.2"), _sub(HEAD2, "0.2.2")]))
    clock.now += 60
    events = tracker.apply_gateway(GW1, _read(MODULES_OLD, [_sub(HEAD1, "0.2.3")]))
    assert [(e["device"], e["module"], e["from"], e["to"]) for e in events] == [
        (HEAD1, "zigbee", "0.2.2", "0.2.3")
    ]
    # HEAD2 was not in this pass (sub.list without it, verSw missing...): kept, never "removed".
    assert tracker.software_build_id(HEAD2) == "0.2.2"
    events = tracker.apply_gateway(GW1, _read(MODULES_OLD, [_sub(HEAD2, None)]))
    assert events == [] and tracker.software_build_id(HEAD2) == "0.2.2"
    # A gateway change is not recorded as a sub-device's last change.
    assert GW1 not in tracker.last_change


def test_failed_reads_change_nothing_and_keep_pending() -> None:
    clock = _Clock()
    tracker = FirmwareTracker(clock=clock)
    tracker.apply_gateway(GW1, _read(MODULES_OLD, [], updates=[{"version": "5.29.0"}]))
    assert tracker.pending[GW1] is True
    before = dict(tracker.read_ts)
    clock.now += 60
    assert tracker.apply_gateway(GW1, GatewayRead()) == []
    assert tracker.read_ts == before
    # The update check failed this time (None): the last known flag stands.
    clock.now += 60
    tracker.apply_gateway(
        GW1, GatewayRead(modules={"main": "5.28.7"}, modules_pending=None, updates_pending=None)
    )
    assert tracker.pending[GW1] is True
    tracker.apply_gateway(
        GW1, GatewayRead(modules={"main": "5.28.7"}, modules_pending=False, updates_pending=False)
    )
    assert tracker.pending[GW1] is False


def test_change_dated_by_the_message_center() -> None:
    clock = _Clock()
    tracker = FirmwareTracker(clock=clock)
    assert tracker.note_messages([]) == set()  # first read seeds
    tracker.apply_gateway(GW1, _read(MODULES_OLD, []))
    completed = T0 + 1800
    clock.now = T0 + 3600
    fresh = tracker.note_messages(
        parse_messages(
            [
                _msg("old", T0 - 100, GW1),  # before the previous read: not this change
                _msg("zb", completed + 60, GW1, content='"Gateway" Zigbee module update done'),
                _msg("main", completed, GW1),
                _msg("bat", completed + 5, GW1, code="SMART_MSG_V3", msg_type=4),
            ]
        )
    )
    assert fresh == {GW1}
    events = tracker.apply_gateway(GW1, _read(MODULES_NEW, []))
    assert len(events) == 1
    assert events[0]["source"] == "message_center"
    assert events[0]["at"] == datetime.fromtimestamp(completed).astimezone().isoformat(
        timespec="seconds"
    )
    assert tracker.last_change[GW1]["source"] == "message_center"


def test_message_mark_seeds_then_reports_only_new() -> None:
    tracker = FirmwareTracker(clock=_Clock())
    backlog = parse_messages([_msg("a", T0, GW1), _msg("b", T0, GW2)])
    assert tracker.note_messages(backlog) == set()  # backlog only seeds
    assert tracker.note_messages(backlog) == set()
    more = parse_messages([_msg("a", T0, GW1), _msg("b", T0, GW2), _msg("c", T0 + 9, GW2)])
    assert tracker.note_messages(more) == {GW2}
    assert tracker.note_messages(more) == set()


def test_gateways_payload_has_no_placeholder() -> None:
    clock = _Clock()
    tracker = FirmwareTracker(clock=clock)
    fleet = [_gateway(GW1), _gateway(GW2, "Gateway 2", online=False), _head()]
    tracker.apply_gateway(GW1, _read(MODULES_OLD, [], updates=[]))
    payload = tracker.gateways_payload(fleet)
    assert set(payload) == {GW1, GW2}
    assert payload[GW1] == {
        "name": "Gateway 1",
        "online": True,
        "main_version": "5.28.7",
        "zigbee_version": "1.0.9",
        "update_pending": False,
        "last_change": None,
        "read_at": datetime.fromtimestamp(T0).astimezone().isoformat(timespec="seconds"),
    }
    # Never read: nulls, not guesses.
    assert payload[GW2] == {
        "name": "Gateway 2",
        "online": False,
        "main_version": None,
        "zigbee_version": None,
        "update_pending": None,
        "last_change": None,
        "read_at": None,
    }


# --- persistence --------------------------------------------------------------------------------


def test_state_round_trip_is_private(tmp_path: Path) -> None:
    clock = _Clock()
    tracker = FirmwareTracker(clock=clock)
    tracker.note_messages(parse_messages([_msg("a", T0, GW1)]))
    tracker.apply_gateway(GW1, _read(MODULES_OLD, [_sub(HEAD1, "0.2.2")]))
    clock.now += 60
    tracker.apply_gateway(GW1, _read(MODULES_NEW, [_sub(HEAD1, "0.2.2")]))
    assert tracker.save(tmp_path)
    path = tmp_path / FIRMWARE_FILE
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    # The message mark holds digests, never a message id.
    assert '"a"' not in path.read_text()

    again = FirmwareTracker.load(tmp_path, clock=clock)
    assert again.versions == tracker.versions
    assert again.read_ts == tracker.read_ts
    assert again.pending == tracker.pending
    assert again.last_change == tracker.last_change
    assert again.mark == tracker.mark
    # The memory survives a restart: the same versions give no event.
    clock.now += 60
    assert again.apply_gateway(GW1, _read(MODULES_NEW, [_sub(HEAD1, "0.2.2")])) == []


def test_unreadable_or_foreign_state_reseeds(tmp_path: Path) -> None:
    assert FirmwareTracker.load(None).versions == {}
    assert FirmwareTracker.load(tmp_path).versions == {}
    (tmp_path / FIRMWARE_FILE).write_text("{not json")
    assert FirmwareTracker.load(tmp_path).versions == {}
    (tmp_path / FIRMWARE_FILE).write_text(json.dumps({"format": 99, "versions": {GW1: {}}}))
    assert FirmwareTracker.load(tmp_path).versions == {}
    raw = {
        "format": 1,
        "versions": {GW1: {"main": "5.28.7", "bad": 3}, HEAD1: "junk"},
        "read_ts": {GW1: T0, GW2: "x"},
        "pending": {GW1: False, GW2: "x"},
        "last_change": {GW1: {"to": "5.28.7"}, GW2: "x"},
        "mark": "junk",
    }
    loaded = FirmwareTracker.from_dict(raw)
    assert loaded.versions == {GW1: {"main": "5.28.7"}}
    assert loaded.read_ts == {GW1: T0}
    assert loaded.pending == {GW1: False}
    assert loaded.last_change == {GW1: {"to": "5.28.7"}}
    assert loaded.mark is None
    assert not FirmwareTracker().save(None)
    blocker = tmp_path / "file"
    blocker.write_text("")
    assert not FirmwareTracker().save(blocker / "sub")


# --- requests: budget and read-only routes -------------------------------------------------------


class _FakeCloud:
    """Records every request; answers the three firmware reads and the message list."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []
        self.modules: dict[str, Any] = {GW1: MODULES_OLD, GW2: MODULES_OLD}
        self.subs: dict[str, Any] = {
            GW1: [_sub(HEAD1, "0.2.2", rssi=RSSI_PLACEHOLDER)],
            GW2: [_sub(HEAD2, "0.2.2")],
        }
        self.messages: list[dict[str, Any]] = []
        self.fail: set[str] = set()

    async def async_firmware_modules(self, dev_id: str) -> Any:
        self.calls.append(("modules", dev_id))
        if "modules" in self.fail:
            raise RuntimeError("boom")
        return self.modules[dev_id]

    async def async_firmware_updates(self, dev_id: str) -> Any:
        self.calls.append(("updates", dev_id))
        if "updates" in self.fail:
            raise RuntimeError("boom")
        return [PRODUCT_VERSION]

    async def async_sub_devices(self, dev_id: str) -> Any:
        self.calls.append(("subs", dev_id))
        if "subs" in self.fail:
            raise RuntimeError("boom")
        return self.subs[dev_id]

    async def async_list_messages(self) -> Any:
        self.calls.append(("messages", ""))
        if "messages" in self.fail:
            raise RuntimeError("boom")
        return parse_messages(self.messages)


async def test_pass_reads_three_times_per_gateway_never_per_head() -> None:
    cloud = _FakeCloud()
    tracker = FirmwareTracker(clock=_Clock())
    fleet = [_gateway(GW1), _gateway(GW2, "Gateway 2"), _head(), _head(HEAD2, "Room 2", GW2)]
    await async_firmware_pass(cloud, tracker, fleet, spacing=0)
    assert sorted(cloud.calls) == sorted(
        (kind, gw) for gw in (GW1, GW2) for kind in ("modules", "updates", "subs")
    )
    assert not any(dev in (HEAD1, HEAD2) for _, dev in cloud.calls)
    assert tracker.software_build_id(HEAD2) == "0.2.2"
    assert tracker.pending == {GW1: False, GW2: False}

    cloud.calls.clear()
    await async_firmware_pass(cloud, tracker, fleet, only={GW2}, spacing=0)
    assert {gw for _, gw in cloud.calls} == {GW2}


async def test_pass_survives_failed_reads() -> None:
    cloud = _FakeCloud()
    cloud.fail = {"updates", "subs"}
    tracker = FirmwareTracker(clock=_Clock())
    await async_firmware_pass(cloud, tracker, [_gateway()], spacing=0)
    assert tracker.versions[GW1] == {"main": "5.28.7", "zigbee": "1.0.9"}
    cloud.fail = {"modules", "updates", "subs"}
    assert await async_firmware_pass(cloud, tracker, [_gateway()], spacing=0) == []


async def test_bridge_client_methods_are_read_only_routes() -> None:
    from pydanfoss_cloud.client import CloudClient

    client = CloudClient("u", "p", "33", "sk", "d" * 44, "ck", sid="s", ecode="e")
    seen: list[tuple[str, str, Any]] = []

    async def fake_request(api: str, version: str, body: Any = None, extra: Any = None) -> Any:
        seen.append((api, version, body))
        return []

    client._request = fake_request  # type: ignore[method-assign]
    await client.async_firmware_modules(GW1)
    await client.async_firmware_updates(GW1)
    await client.async_sub_devices(GW1)
    assert seen == [
        ("m.thing.firmware.upgrade.info.get", "1.0", {"devId": GW1}),
        ("m.thing.device.product.check.for.updates", "1.0", {"devId": GW1}),
        ("smartlife.m.device.sub.list", "1.0", {"meshId": GW1}),
    ]
    assert not any("rssi" in api or "upgrade.confirm" in api for api, _, _ in seen)


# --- the loop ---------------------------------------------------------------------------------


async def _wait_for(cond: Any, limit: float = 2.0) -> None:
    end = asyncio.get_running_loop().time() + limit
    while not cond():
        assert asyncio.get_running_loop().time() < end, "condition not reached"
        await asyncio.sleep(0.01)


async def test_loop_reads_messages_first_then_wakes_on_a_new_firmware_message() -> None:
    cloud = _FakeCloud()
    cloud.messages = [_msg("seed", T0, GW1)]
    clock = _Clock()
    tracker = FirmwareTracker(clock=clock)
    fleet = [_gateway(GW1), _gateway(GW2, "Gateway 2"), _head()]
    events: list[dict[str, Any]] = []
    gateways_published: list[int] = []
    saves: list[int] = []
    stop = asyncio.Event()
    task = asyncio.create_task(
        async_run_firmware(
            cloud,
            fleet,
            tracker,
            publish_gateways=lambda: gateways_published.append(1),
            publish_event=events.append,
            save=lambda: saves.append(1),
            stop=stop,
            interval=10,  # raised to the one-hour floor: one full pass only in this test
            message_interval=0.05,
            start_delay=0,
            spacing=0,
        )
    )
    await _wait_for(lambda: len([c for c in cloud.calls if c[0] == "subs"]) == 2)
    assert cloud.calls[0] == ("messages", "")  # messages first, to date a change
    assert gateways_published and saves

    # The wave reaches GW1: the next message read wakes a pass of GW1 alone.
    clock.now = T0 + 600
    cloud.modules[GW1] = MODULES_NEW
    cloud.messages = [_msg("seed", T0, GW1), _msg("done", T0 + 500, GW1)]
    await _wait_for(lambda: bool(events))
    stop.set()
    await task
    assert [c for c in cloud.calls if c[0] == "subs"] == [
        ("subs", GW1),
        ("subs", GW2),
        ("subs", GW1),
    ]
    assert events[0]["device"] == GW1 and events[0]["to"] == "5.28.10"
    assert events[0]["source"] == "message_center"


async def test_loop_survives_failing_publish_and_save(caplog) -> None:
    """A transport or disk error in a callback is logged; the task keeps tracking."""
    cloud = _FakeCloud()
    cloud.messages = [_msg("seed", T0, GW1)]
    clock = _Clock()
    tracker = FirmwareTracker(clock=clock)
    fleet = [_gateway(GW1), _head()]
    attempts: dict[str, list[Any]] = {"event": [], "gateways": [], "save": []}

    def _boom(kind: str) -> Any:
        def _fail(*args: Any) -> None:
            attempts[kind].append(args)
            raise OSError(f"{kind} down")

        return _fail

    stop = asyncio.Event()
    task = asyncio.create_task(
        async_run_firmware(
            cloud,
            fleet,
            tracker,
            publish_gateways=_boom("gateways"),
            publish_event=_boom("event"),
            save=_boom("save"),
            stop=stop,
            interval=10,
            message_interval=0.05,
            start_delay=0,
            spacing=0,
        )
    )
    await _wait_for(lambda: bool(attempts["gateways"]))  # first pass done despite failures
    clock.now = T0 + 600
    cloud.modules[GW1] = MODULES_NEW
    cloud.messages = [_msg("seed", T0, GW1), _msg("done", T0 + 500, GW1)]
    await _wait_for(lambda: len(attempts["event"]) == 1)
    # Still alive: a second wave is read and its event attempted too.
    clock.now = T0 + 1200
    cloud.modules[GW1] = [dict(MODULES_NEW[0], currentVersion="5.28.11"), MODULES_NEW[1]]
    cloud.messages = [*cloud.messages, _msg("again", T0 + 1100, GW1)]
    await _wait_for(lambda: len(attempts["event"]) == 2)
    assert not task.done()
    stop.set()
    await task
    assert [a[0]["to"] for a in attempts["event"]] == ["5.28.10", "5.28.11"]
    assert len(attempts["gateways"]) >= 3 and attempts["save"]
    assert "publishing bridge/event failed" in caplog.text
    assert tracker.versions[GW1]["main"] == "5.28.11"


async def test_loop_waits_for_gateways_and_tolerates_message_failures(monkeypatch) -> None:
    cloud = _FakeCloud()
    cloud.fail = {"messages"}
    fleet: list[Any] = []
    stop = asyncio.Event()
    monkeypatch.setattr(firmware, "NO_GATEWAY_RETRY_S", 0.02)
    task = asyncio.create_task(
        async_run_firmware(
            cloud,
            fleet,
            FirmwareTracker(clock=_Clock()),
            publish_gateways=lambda: None,
            publish_event=lambda e: None,
            save=lambda: None,
            stop=stop,
            message_interval=3600,
            start_delay=0,
            spacing=0,
        )
    )
    await asyncio.sleep(0.05)
    assert all(kind == "messages" for kind, _ in cloud.calls)
    fleet.append(_gateway())
    await _wait_for(lambda: ("subs", GW1) in cloud.calls)
    stop.set()
    await task


async def test_loop_wakes_every_gateway_for_an_unknown_source() -> None:
    cloud = _FakeCloud()
    fleet = [_gateway(GW1), _gateway(GW2, "Gateway 2")]
    stop = asyncio.Event()
    task = asyncio.create_task(
        async_run_firmware(
            cloud,
            fleet,
            FirmwareTracker(clock=_Clock()),
            publish_gateways=lambda: None,
            publish_event=lambda e: None,
            save=lambda: None,
            stop=stop,
            message_interval=0.05,
            start_delay=0,
            spacing=0,
        )
    )
    await _wait_for(lambda: len([c for c in cloud.calls if c[0] == "subs"]) == 2)
    cloud.messages = [_msg("head", T0, HEAD1, content='"Room 1" Zigbee module update done')]
    await _wait_for(lambda: len([c for c in cloud.calls if c[0] == "subs"]) == 4)
    stop.set()
    await task


# --- codec (B2) ---------------------------------------------------------------------------------


def test_descriptor_carries_software_build_id_symmetrically() -> None:
    plain = encode_z2m_descriptor(_head())
    assert "software_build_id" not in plain and "date_code" not in plain
    assert decode_z2m_descriptor(plain).software_build_id is None  # type: ignore[union-attr]

    entry = encode_z2m_descriptor(
        DanfossDevice(id=HEAD1, name="Room 1", category="head", software_build_id="0.2.2")
    )
    assert entry["software_build_id"] == "0.2.2" and entry["date_code"] == ""
    assert decode_z2m_descriptor(entry).software_build_id == "0.2.2"  # type: ignore[union-attr]

    # A native Zigbee2MQTT entry carries the same field: read the same way.
    native = {
        "friendly_name": "Room 2",
        "ieee_address": "0x00000000000000a1",
        "definition": {"vendor": "Danfoss", "model": "014G2461"},
        "software_build_id": "01.02.0008 01.02",
        "date_code": "20210217",
    }
    assert decode_z2m_descriptor(native).software_build_id == "01.02.0008 01.02"  # type: ignore[union-attr]
    native["software_build_id"] = 42
    assert decode_z2m_descriptor(native).software_build_id == "42"  # type: ignore[union-attr]
    native["software_build_id"] = " "
    assert decode_z2m_descriptor(native).software_build_id is None  # type: ignore[union-attr]


# --- bridge wiring (B1-B4 end to end) ------------------------------------------------------------


class _MemTransport:
    def __init__(self) -> None:
        self.published: list[tuple[str, str, bool]] = []
        self.subs: dict[str, Any] = {}

    def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
        self.published.append((topic, payload, retain))

    def subscribe(self, topic: str, callback: Any) -> None:
        self.subs[topic] = callback

    def last(self, topic: str) -> tuple[str, bool] | None:
        for t, p, r in reversed(self.published):
            if t == topic:
                return p, r
        return None


def _bridge_cloud(fleet: list[DanfossDevice], fw: _FakeCloud) -> SimpleNamespace:
    return SimpleNamespace(
        async_list_devices=AsyncMock(return_value=fleet),
        async_list_room_groups=AsyncMock(return_value=[]),
        async_list_holidays=AsyncMock(return_value=[]),
        async_close=AsyncMock(return_value=None),
        async_firmware_modules=fw.async_firmware_modules,
        async_firmware_updates=fw.async_firmware_updates,
        async_sub_devices=fw.async_sub_devices,
        async_list_messages=fw.async_list_messages,
    )


async def test_bridge_publishes_gateways_event_and_build_ids(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(firmware, "START_DELAY_S", 0.0)
    monkeypatch.setattr(firmware, "GATEWAY_SPACING_S", 0.0)
    # Stored memory from before the wave: GW1 on 5.28.7.
    seeded = FirmwareTracker(clock=_Clock())
    seeded.apply_gateway(GW1, _read(MODULES_OLD, [_sub(HEAD1, "0.2.2")]))
    seeded.save(tmp_path)

    fw = _FakeCloud()
    fw.modules[GW1] = MODULES_NEW
    fleet = [_gateway(GW1), _head()]
    transport = _MemTransport()
    stop = asyncio.Event()
    task = asyncio.create_task(
        async_run_bridge(
            BridgeConfig(poll_interval=0, state_dir=tmp_path),
            transport=transport,  # type: ignore[arg-type]
            client=_bridge_cloud(fleet, fw),  # type: ignore[arg-type]
            stop_event=stop,
        )
    )
    await _wait_for(lambda: transport.last("danfoss2mqtt/bridge/event") is not None)
    stop.set()
    await task

    event_raw, event_retained = transport.last("danfoss2mqtt/bridge/event")  # type: ignore[misc]
    assert event_retained is False
    event = json.loads(event_raw)
    assert (event["type"], event["device"], event["module"], event["from"], event["to"]) == (
        "firmware_changed",
        GW1,
        "main",
        "5.28.7",
        "5.28.10",
    )
    gateways_raw, gateways_retained = transport.last("danfoss2mqtt/bridge/gateways")  # type: ignore[misc]
    assert gateways_retained is True
    gw = json.loads(gateways_raw)[GW1]
    assert gw["main_version"] == "5.28.10" and gw["update_pending"] is False
    assert gw["last_change"]["from"] == "5.28.7"
    stored = json.loads((tmp_path / FIRMWARE_FILE).read_text())
    assert stored["versions"][GW1]["main"] == "5.28.10"


def test_daemon_descriptor_and_gateways_topic() -> None:
    transport = _MemTransport()
    daemon = StandaloneDanfoss2MqttDaemon(transport)
    fleet = [_gateway(), _head()]
    # Tracking off: no software_build_id, no bridge/gateways.
    daemon.publish_fleet(fleet)
    daemon.publish_gateways()
    devices = json.loads(transport.last("danfoss2mqtt/bridge/devices")[0])  # type: ignore[index]
    assert "software_build_id" not in devices[0]
    assert transport.last("danfoss2mqtt/bridge/gateways") is None

    tracker = FirmwareTracker(clock=_Clock())
    tracker.apply_gateway(GW1, _read(MODULES_OLD, [_sub(HEAD1, "0.2.2")]))
    daemon.firmware = tracker
    daemon.publish_fleet(fleet)
    devices = json.loads(transport.last("danfoss2mqtt/bridge/devices")[0])  # type: ignore[index]
    assert [(d["software_build_id"], d["date_code"]) for d in devices] == [("0.2.2", "")]
    # The gateway itself is not a bridge/devices entry.
    assert [d["danfoss"]["dev_id"] for d in devices] == [HEAD1]

    daemon.publish_gateways()
    count = len(transport.published)
    daemon.publish_gateways()  # unchanged: not republished
    assert len(transport.published) == count
    daemon.publish_gateways([_gateway(online=False), _head()])
    payload, retained = transport.last("danfoss2mqtt/bridge/gateways")  # type: ignore[misc]
    assert retained and json.loads(payload)[GW1]["online"] is False


def test_gateways_publish_retried_after_a_transport_failure() -> None:
    transport = _MemTransport()
    daemon = StandaloneDanfoss2MqttDaemon(transport)
    tracker = FirmwareTracker(clock=_Clock())
    tracker.apply_gateway(GW1, _read(MODULES_OLD, [_sub(HEAD1, "0.2.2")]))
    daemon.firmware = tracker
    fleet = [_gateway(), _head()]

    def _down(topic: str, payload: str, *, retain: bool = False) -> None:
        raise OSError("broker down")

    daemon._transport.publish = _down  # type: ignore[method-assign]
    with pytest.raises(OSError):
        daemon.publish_gateways(fleet)
    del daemon._transport.publish  # back to the recording method
    daemon.publish_gateways(fleet)  # same payload, not marked as sent: published now
    assert transport.last("danfoss2mqtt/bridge/gateways") is not None


async def test_bridge_publishes_retained_gateways_only_on_change(
    tmp_path: Path, monkeypatch
) -> None:
    """No #39 regression: many poll cycles, one firmware change -> few retained messages."""
    monkeypatch.setattr(firmware, "START_DELAY_S", 0.0)
    monkeypatch.setattr(firmware, "GATEWAY_SPACING_S", 0.0)
    seeded = FirmwareTracker(clock=_Clock())
    seeded.apply_gateway(GW1, _read(MODULES_OLD, [_sub(HEAD1, "0.2.2")]))
    seeded.save(tmp_path)
    fw = _FakeCloud()
    fw.modules[GW1] = MODULES_NEW
    fleet = [_gateway(GW1), _head()]
    cloud = _bridge_cloud(fleet, fw)
    transport = _MemTransport()
    stop = asyncio.Event()
    task = asyncio.create_task(
        async_run_bridge(
            BridgeConfig(poll_interval=0, state_dir=tmp_path),
            transport=transport,  # type: ignore[arg-type]
            client=cloud,  # type: ignore[arg-type]
            stop_event=stop,
        )
    )
    await _wait_for(lambda: transport.last("danfoss2mqtt/bridge/event") is not None)
    request = transport.subs["danfoss2mqtt/bridge/request/+"]
    for _ in range(5):  # five more full poll cycles, forced by bridge/request/refresh
        polls = cloud.async_list_devices.await_count
        request("danfoss2mqtt/bridge/request/refresh", "{}")
        await _wait_for(lambda: cloud.async_list_devices.await_count > polls)  # noqa: B023
    stop.set()
    await task

    def _sent(topic: str) -> list[tuple[str, bool]]:
        return [(p, r) for t, p, r in transport.published if t == f"danfoss2mqtt/bridge/{topic}"]

    gateways = _sent("gateways")
    assert all(retained for _, retained in gateways)
    assert len({p for p, _ in gateways}) == len(gateways)  # never the same payload twice
    assert len(gateways) <= 2  # memory loaded, then the read after the change
    events = _sent("event")
    assert len(events) == 1 and events[0][1] is False  # one real change, one event


async def test_bridge_firmware_off_makes_no_request(monkeypatch) -> None:
    monkeypatch.setattr(firmware, "START_DELAY_S", 0.0)
    fw = _FakeCloud()
    transport = _MemTransport()
    stop = asyncio.Event()
    task = asyncio.create_task(
        async_run_bridge(
            BridgeConfig(firmware_interval=0),
            transport=transport,  # type: ignore[arg-type]
            client=_bridge_cloud([_gateway(), _head()], fw),  # type: ignore[arg-type]
            stop_event=stop,
        )
    )
    await asyncio.sleep(0.1)
    stop.set()
    await task
    assert fw.calls == []
    assert transport.last("danfoss2mqtt/bridge/gateways") is None


def test_firmware_interval_option(tmp_path: Path, monkeypatch) -> None:
    opts = tmp_path / "options.json"
    opts.write_text(json.dumps({"firmware_interval": 0}))
    args = build_arg_parser().parse_args(["--options", str(opts)])
    assert load_bridge_config(args).firmware_interval == 0
    args = build_arg_parser().parse_args(["--firmware-interval", "7200"])
    assert load_bridge_config(args).firmware_interval == 7200
    monkeypatch.setenv("DANFOSS_FIRMWARE_INTERVAL", "3600")
    assert load_bridge_config(build_arg_parser().parse_args([])).firmware_interval == 3600
    monkeypatch.delenv("DANFOSS_FIRMWARE_INTERVAL")
    assert load_bridge_config(build_arg_parser().parse_args([])).firmware_interval == 43200
