"""Danfoss Icon behind a Danfoss gateway: never a head, never written, read like Zigbee2MQTT's."""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from test_bridge_daemon import _fake_cloud, _head, _MemTransport
from test_client import _client

from pydanfoss_cloud import (
    classify_z2m_descriptor,
    decode_device,
    decode_icon_descriptor,
    decode_icon_state,
    decode_z2m_descriptor,
    encode_cloud_icon_state,
)
from pydanfoss_cloud.bridge_daemon import (
    BridgeConfig,
    StandaloneDanfoss2MqttDaemon,
    async_run_bridge,
)
from pydanfoss_cloud.client import CloudWriteError
from pydanfoss_cloud.const import ICON_MODULE_PRODUCT, ICON_ROOM_PRODUCT
from pydanfoss_cloud.rooms import Room
from pydanfoss_cloud.writes import write_allowed

# Synthetic values on the DPs of an Icon room thermostat.
DPS = {
    "1": False,
    "2": "at_home",
    "3": "NoHeat",
    "16": 210,
    "18": 350,
    "24": 187,
    "27": 50,
    "30": False,
    "34": 80,
    "101": 243,
    "108": 180,
    "114": 200,
    "116": 280,
    "117": "Floor",
    "118": 210,
    "119": 170,
    "121": 150,
    "124": True,
    "125": "heating",
    "140": "Inactive",
    "141": "hot",
}


def _raw(pid: str = ICON_ROOM_PRODUCT, category: str = "wk", dps: dict | None = None) -> dict:
    return {
        "devId": "icon_1",
        "name": "Floor room",
        "category": category,
        "productId": pid,
        "meshId": "gw",
        "nodeId": "aa01",
        "isOnline": True,
        "dps": DPS if dps is None else dps,
    }


@pytest.mark.parametrize("category", ["wk", "wkf", "kg", "wsdcg", "", None])
def test_icon_thermostat_is_never_a_head_a_sensor_or_a_relay(category) -> None:
    dev = decode_device(_raw(category=category))
    assert dev.is_floor_heating
    assert not (dev.is_head or dev.is_sensor or dev.is_relay or write_allowed(dev))
    assert (dev.window_detection, dev.viewing_direction, dev.setpoint) == (None, None, None)


def test_icon_module_is_no_known_device_and_a_head_stays_one() -> None:
    assert decode_device(_raw(ICON_MODULE_PRODUCT)).category == "other"
    assert decode_device(_raw("03wvrwpv")).is_head


def test_state_is_read_back_by_the_zigbee2mqtt_icon_decoder() -> None:
    from pydanfoss_cloud.z2m_contract import encode_z2m_descriptor, encode_z2m_state

    dev = decode_device(_raw())
    entry = encode_z2m_descriptor(dev)
    assert classify_z2m_descriptor(entry) is None
    assert decode_z2m_descriptor(entry) is None
    icon = decode_icon_descriptor(entry)
    assert icon is not None and not icon.is_controller
    decode_icon_state(icon, encode_z2m_state(dev))
    room = icon.rooms[1]
    assert (room.temperature, room.setpoint, room.floor_temperature) == (18.7, 21.0, 24.3)
    assert (room.battery, icon.action(room)) == (80.0, "idle")
    # Everything gone: the last values must not stay.
    decode_icon_state(icon, encode_cloud_icon_state({}))
    assert (room.temperature, room.setpoint, room.floor_temperature) == (None, None, None)
    assert (room.battery, icon.action(room)) == (None, None)


@pytest.mark.parametrize(
    ("changes", "expected"),
    [
        ({}, 21.0),
        ({"2": "leaving_home"}, None),  # DP 16 still shows comfort
        ({"2": "leaving_home", "16": 170}, 17.0),
        ({"2": "holiday", "16": 150}, 15.0),
        ({"2": "manual", "16": 200}, 20.0),
        ({"2": "unknown"}, None),
        ({"16": None}, None),
        ({"16": True, "118": True}, None),
        ({"16": 9999, "118": 9999}, None),
    ],
)
def test_setpoint_only_when_nothing_contradicts_it(changes, expected) -> None:
    assert encode_cloud_icon_state({**DPS, **changes})["occupied_heating_setpoint"] == expected


@pytest.mark.parametrize(
    ("changes", "output", "water"),
    [
        ({}, "inactive", "hot_water_flow_in_pipes"),
        ({"140": "active", "3": "Heat"}, "active", "hot_water_flow_in_pipes"),
        (
            {"140": "active", "3": "Cool", "125": "cooling", "141": "cool"},
            "active",
            "cool_water_flow_in_pipes",
        ),
        ({"140": "active", "141": "cool"}, None, None),  # the DPs disagree
        ({"140": "active", "141": None, "125": None}, None, None),
        ({"140": True}, None, "hot_water_flow_in_pipes"),
    ],
)
def test_output_only_when_heating_and_cooling_are_told_apart(changes, output, water) -> None:
    state = encode_cloud_icon_state({**DPS, **changes})
    assert (state["output_status"], state["system_status_water_232"]) == (output, water)


def test_floor_temperature_needs_a_floor_sensor() -> None:
    assert encode_cloud_icon_state({**DPS, "124": False})["temperature"] is None
    assert encode_cloud_icon_state({**DPS, "101": -3276})["temperature"] is None


@pytest.mark.parametrize("pid", [ICON_ROOM_PRODUCT, ICON_MODULE_PRODUCT])
async def test_client_refuses_every_write_to_an_icon(pid) -> None:
    client = _client()
    client.async_get_homes = AsyncMock(return_value=[{"gid": "h"}])  # type: ignore[method-assign]
    sent: list[str] = []

    async def _request(api: str, *_args, **_kwargs):
        sent.append(api)
        if api == "m.life.my.group.device.group.list":
            return [{"id": 5, "name": "Floor room", "productId": pid}]
        if api == "m.life.my.group.device.relation.list":
            return {"5": [{"id": 5, "children": {"6": [{"id": "icon_1"}]}}]}
        if api == "tuya.m.my.group.device.list":
            return [_raw(pid)]
        return []

    client._request = _request  # type: ignore[method-assign]
    week = {"mon": [{"start": "08:00", "end": "17:00"}]}
    for call in (
        lambda: client.async_write_week_day("5", pid, "0100000", []),
        lambda: client.async_write_setting("icon_1", pid, {"118": 210}),
        lambda: client.async_set_group_setpoint("5", pid, {"118": 210}),
        lambda: client.async_set_room_setpoint("icon_1", {"118": 210}),
        lambda: client.async_group_publish(5, {"2": "at_home"}),
        lambda: client.async_restore_schedule({"type": "room", "id": "5"}),
        lambda: client.async_restore_schedule({"type": "device", "id": "icon_1"}),
        lambda: client.async_set_schedule_days({"type": "room", "id": "5"}, week),
        lambda: client.async_set_schedule_days({"type": "device", "id": "icon_1"}, week),
    ):
        with pytest.raises(CloudWriteError, match="read only"):
            await call()
    assert not [a for a in sent if a.endswith((".delete", ".create", ".change", ".publish"))]


async def test_client_refuses_a_room_listed_without_its_product() -> None:
    client = _client()
    client.async_get_homes = AsyncMock(return_value=[{"gid": "h"}])  # type: ignore[method-assign]
    answers = {
        "tuya.m.my.group.device.list": [_raw()],
        "m.life.my.group.device.group.list": [{"id": 5, "name": "Floor room"}],
        "m.life.my.group.device.relation.list": {
            "5": [
                {"id": 5, "children": {"6": [{"id": "icon_1"}]}},
                {"id": 6, "children": {"6": [{"id": "head_1"}]}},
            ]
        },
    }
    client._request = AsyncMock(side_effect=lambda api, *a, **k: answers.get(api, []))  # type: ignore[method-assign]
    await client.async_list_devices()
    await client.async_list_room_groups()
    for call in (
        lambda: client.async_restore_schedule({"type": "room", "id": "5"}),
        lambda: client.async_group_publish(5, {"2": "at_home"}),
        lambda: client.async_device_reset("icon_1"),
    ):
        with pytest.raises(CloudWriteError, match="read only"):
            await call()
    await client.async_group_publish(6, {"2": "at_home"})  # a radiator room still goes through


@pytest.mark.parametrize("members_read", [True, False])
async def test_first_request_after_a_start_checks_a_room_without_product(members_read) -> None:
    """Nothing read yet, and the cloud does not say what the room holds: never written blindly."""
    client = _client()
    client.async_get_homes = AsyncMock(return_value=[{"gid": "h"}])  # type: ignore[method-assign]
    relation = {
        "5": [
            {"id": 5, "children": {"6": [{"id": "icon_1"}]}},
            {"id": 6, "children": {"6": [{"id": "head_1"}]}},
        ]
    }
    answers = {
        "tuya.m.my.group.device.list": [_raw(), {**_raw("03wvrwpv"), "devId": "head_1"}],
        "m.life.my.group.device.group.list": [{"id": 5}, {"id": 6}],
        "m.life.my.group.device.relation.list": relation if members_read else None,
    }
    request = AsyncMock(side_effect=lambda api, *a, **k: answers.get(api, []))
    client._request = request  # type: ignore[method-assign]
    days = {"mon": [{"start": "08:00", "end": "17:00"}]}
    icon, heads = {"type": "room", "id": "5"}, {"type": "room", "id": "6"}
    for call in (
        lambda: client.async_set_schedule_days(icon, days),
        lambda: client.async_restore_schedule(icon),
        lambda: client.async_set_group_setpoint("5", None, {"118": 210}),
    ):
        with pytest.raises(CloudWriteError):
            await call()
    sent = [c.args[0] for c in request.await_args_list]
    assert not [a for a in sent if a.endswith((".delete", ".create", ".change", ".publish"))]
    if members_read:  # a radiator room without a product id still gets its schedule
        assert (await client.async_set_schedule_days(heads, days))["days_written"] == ["mon"]


async def test_bridge_shows_the_icon_and_writes_nothing(caplog) -> None:
    icon, head = decode_device(_raw()), _head("dev_a", "Radiator room")
    client: SimpleNamespace = _fake_cloud([icon, head])
    client.async_list_room_groups.return_value = [
        Room("5", "Floor room", ICON_ROOM_PRODUCT, "h", ("icon_1",)),
        Room("6", "Unknown product", None, "h", ("icon_1",)),
        Room("7", "Radiator room", "03wvrwpv", "h", ("dev_a",)),
    ]
    transport = _MemTransport()
    stop = asyncio.Event()
    task = asyncio.create_task(
        async_run_bridge(
            BridgeConfig(base_topic="d", poll_interval=30),
            transport=transport,  # type: ignore[arg-type]
            client=client,  # type: ignore[arg-type]
            stop_event=stop,
        )
    )
    await asyncio.sleep(0.05)
    last = {topic: payload for topic, payload, _ in transport.published}
    transport.subs["d/+/set"](
        "d/Floor room/set", json.dumps({"occupied_heating_setpoint": 20, "child_lock": "LOCK"})
    )
    await asyncio.sleep(0.05)
    stop.set()
    await task
    entry = next(e for e in json.loads(last["d/bridge/devices"]) if e["danfoss"]["set_keys"] == [])
    assert (entry["friendly_name"], entry["definition"]["model"]) == ("Floor room", "Icon")
    assert json.loads(last["d/Floor room"])["local_temperature"] == 18.7
    assert last["d/Floor room/availability"] == "online"
    assert [r["group_id"] for r in json.loads(last["d/bridge/rooms"])] == ["7"]
    assert "Icon is read only" in caplog.text
    client.async_set_room_setpoint.assert_not_awaited()


@pytest.mark.parametrize("pid", [ICON_ROOM_PRODUCT, ICON_MODULE_PRODUCT])
def test_a_push_does_not_touch_an_icon(pid, monkeypatch) -> None:
    from pydanfoss_cloud import bridge_daemon
    from pydanfoss_cloud.cloud_dp199 import Dp199Decode

    monkeypatch.setattr(
        bridge_daemon, "decode_dp199", lambda _raw: Dp199Decode(0x0201, 0x0A, None, {"battery": 50})
    )
    transport = _MemTransport()
    daemon = StandaloneDanfoss2MqttDaemon(transport, base_topic="d")  # type: ignore[arg-type]
    daemon.publish_fleet([decode_device(_raw(pid))], rooms=[])
    before = len(transport.published)
    assert (
        daemon.apply_cloud_push("aa01", {"199": "x", "3": "Heat", "169": 2500, "171": 2000}) is None
    )
    assert len(transport.published) == before
