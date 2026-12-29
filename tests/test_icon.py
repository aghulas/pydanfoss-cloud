"""Danfoss Icon / Icon2 floor heating, read only.

No Icon at hand. The shape of the messages (suffixes, ``null`` rooms, -327.68, model id mix-up) is
the one owners published; ids, names and values here are made up.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

import pytest

import pydanfoss_cloud
from pydanfoss_cloud import classify_z2m_descriptor, decode_z2m_descriptor, icon
from pydanfoss_cloud.icon import (
    decode_icon_descriptor,
    decode_icon_state,
    is_icon_descriptor,
    update_icon_descriptor,
)
from pydanfoss_cloud.relay_shadow import RelayShadow
from pydanfoss_cloud.relay_z2m import Z2mRelayShadow
from pydanfoss_cloud.room_coordinator import RoomCoordinator
from pydanfoss_cloud.room_store import RoomStore

ROOM = {"clusters": {"input": ["genBasic", "genPowerCfg", "hvacThermostat"], "output": []}}
CONTROLLER = {"clusters": {"input": ["genBasic", "haDiagnostic"], "output": ["genOta"]}}


def _entry(model: str, model_id: str, rooms: tuple[int, ...] = (), controller: bool = True) -> dict:
    endpoints = {str(n): ROOM for n in rooms}
    if controller:
        endpoints["232"] = CONTROLLER
    return {
        "ieee_address": "0xAAAA",
        "friendly_name": "floor",
        "manufacturer": "Danfoss",
        "model_id": model_id,
        "software_build_id": "01.02",
        "endpoints": endpoints,
        "definition": {"vendor": "Danfoss", "model": model, "description": "Main Controller"},
    }


def _dev(*args: Any, **kwargs: Any) -> icon.IconDevice:
    dev = decode_icon_descriptor(_entry(*args, **kwargs))
    assert dev is not None
    return dev


# --- which device is it --------------------------------------------------------------------


@pytest.mark.parametrize(
    ("model", "model_id", "generation"), [("Icon", "0x0200", 1), ("Icon2", "0x0210", 2)]
)
def test_controller_with_its_rooms(model: str, model_id: str, generation: int) -> None:
    dev = _dev(model, model_id, (1, 2, 4))
    assert dev.is_controller
    assert dev.generation == generation
    assert dev.declared_rooms == {1, 2, 4}
    assert dev.rooms == {}  # nothing heard yet
    assert (dev.id, dev.name, dev.software_build_id) == ("0xAAAA", "floor", "01.02")


def test_thermostat_paired_on_its_own() -> None:
    dev = _dev("Icon2", "0x8040", (1,), controller=False)
    assert not dev.is_controller
    assert dev.declared_rooms == {1}


def test_controller_shown_under_the_model_of_a_thermostat() -> None:
    assert _dev("Icon2", "0x8040", (1, 2, 3)).is_controller


@pytest.mark.parametrize("definition", [None, {"vendor": "Danfoss", "model": "088U2121"}])
def test_known_by_its_zigbee_model(definition: dict | None) -> None:
    entry = {
        "ieee_address": "0x1",
        "manufacturer": "Danfoss",
        "model_id": "0x8042",
        "definition": definition,
    }
    dev = decode_icon_descriptor(entry)
    assert dev is not None and dev.generation == 2 and dev.declared_rooms is None
    assert not is_icon_descriptor({**entry, "manufacturer": "X", "definition": None})


@pytest.mark.parametrize("model", ["014G2461", "014G2480", "014G2479", "701721"])
def test_other_danfoss_devices_are_not_icon(model: str) -> None:
    entry = {"ieee_address": "0x1", "definition": {"vendor": "Danfoss", "model": model}}
    assert decode_icon_descriptor(entry) is None
    assert not is_icon_descriptor({"definition": {"vendor": "Other", "model": "Icon"}})


# --- state ---------------------------------------------------------------------------------


def test_first_generation_message() -> None:
    dev = _dev("Icon", "0x0200", (1, 2))
    decode_icon_state(
        dev,
        {
            "battery_l1": 88,
            "linkquality": 120,
            "local_temperature_l1": 20.4,
            "occupied_heating_setpoint_l1": 21,
            "output_status_l1": "active",
            "running_state_l1": "heat",
            "room_status_code_l1": "no_error",
            "temperature_l1": 23.1,
            "local_temperature_l2": None,
            "battery_l2": None,
            "local_temperature_l3": None,
            "multimaster_role_l16": "master",
            "system_status_code_l16": "no_error",
            "system_status_water_l16": "hot_water_flow_in_pipes",
        },
    )
    assert set(dev.rooms) == {1}
    room = dev.rooms[1]
    assert (room.temperature, room.setpoint, room.battery) == (20.4, 21.0, 88.0)
    assert room.floor_temperature == 23.1
    assert room.humidity is None
    assert room.problem is False and room.reachable
    assert dev.action(room) == "heating"
    assert (dev.system_status, dev.cooling) == ("no_error", False)


def test_second_generation_rooms_do_not_mix() -> None:
    dev = _dev("Icon2", "0x0210", tuple(range(1, 16)))
    decode_icon_state(
        dev,
        {
            **{f"local_temperature_{n}": 18 + n / 10 for n in range(1, 16)},
            "humidity_1": 51,
            "humidity_11": 61,
            "output_status_1": "inactive",
            "output_status_11": "active",
            "system_status_water_232": "hot_water_flow_in_pipes",
        },
    )
    assert len(dev.rooms) == 15
    assert (dev.rooms[1].temperature, dev.rooms[11].temperature) == (18.1, 19.1)
    assert (dev.rooms[1].humidity, dev.rooms[11].humidity) == (51.0, 61.0)
    assert dev.action(dev.rooms[1]) == "idle"
    assert dev.action(dev.rooms[11]) == "heating"
    assert dev.action(dev.rooms[2]) is None


def test_only_declared_rooms_exist() -> None:
    dev = _dev("Icon2", "0x0210", (1,))
    decode_icon_state(dev, {"local_temperature_1": 20, "local_temperature_7": 20})
    assert set(dev.rooms) == {1}


def test_endpoints_not_listed_yet() -> None:
    entry = {**_entry("Icon", "0x0200"), "endpoints": {}}
    dev = decode_icon_descriptor(entry)
    assert dev is not None and dev.is_controller and dev.declared_rooms is None
    decode_icon_state(
        dev, {"local_temperature_l3": 20, "local_temperature_l4": None, "battery_l16": 5}
    )
    assert set(dev.rooms) == {3}


def test_message_without_suffix_only_for_a_thermostat_on_its_own() -> None:
    message = {"local_temperature": 20.3, "battery": 81, "humidity": 54, "temperature": -327.68}
    alone = decode_icon_state(_dev("Icon2", "0x8040", (1,), controller=False), message)
    assert (alone.rooms[1].temperature, alone.rooms[1].humidity) == (20.3, 54.0)
    assert alone.rooms[1].floor_temperature is None
    assert decode_icon_state(_dev("Icon2", "0x0210", (1,)), message).rooms == {}


@pytest.mark.parametrize("bad", [-327.68, 655.35, None, True, "20", float("nan")])
def test_invalid_values_are_not_shown(bad: Any) -> None:
    dev = _dev("Icon2", "0x0210", (1,))
    keys = ("local_temperature", "temperature", "humidity", "battery", "occupied_heating_setpoint")
    decode_icon_state(dev, {f"{key}_1": 20 for key in keys})
    decode_icon_state(dev, {f"{key}_1": bad for key in keys})
    room = dev.rooms[1]
    assert room.temperature is room.floor_temperature is room.humidity is None
    assert room.battery is room.setpoint is None


def test_partial_message_keeps_the_rest() -> None:
    dev = _dev("Icon2", "0x0210", (1, 2))
    decode_icon_state(dev, {"local_temperature_1": 20, "occupied_heating_setpoint_1": 21})
    decode_icon_state(dev, {"local_temperature_1": 20.5})
    decode_icon_state(dev, {"linkquality": 3})
    assert (dev.rooms[1].temperature, dev.rooms[1].setpoint) == (20.5, 21.0)


@pytest.mark.parametrize(
    ("code", "status", "problem"),
    [
        ("no_error", "no_error", False),
        (0, "no_error", False),
        ("floor_sensor_disconnected", "floor_sensor_disconnected", True),
        ("rt_touch_error", "rt_touch_error", False),
        (4097, "battery_low", True),
        (8193, "battery_critical", True),
        (0x4001, "unknown_0x4001", True),
        (None, None, None),
    ],
)
def test_room_status(code: Any, status: str | None, problem: bool | None) -> None:
    dev = _dev("Icon2", "0x0210", (1,))
    decode_icon_state(dev, {"local_temperature_1": 20, "room_status_code_1": code})
    assert (dev.rooms[1].status, dev.rooms[1].problem) == (status, problem)


def test_lost_thermostat_is_not_current() -> None:
    dev = _dev("Icon", "0x0200", (1,))
    decode_icon_state(
        dev,
        {"local_temperature_l1": 20, "output_status_l1": "active", "room_status_code_l1": 257},
    )
    room = dev.rooms[1]
    assert not room.reachable and room.problem
    assert dev.action(room) is None


def test_open_output_with_cold_water_is_cooling() -> None:
    dev = _dev("Icon2", "0x0210", (1,))
    decode_icon_state(
        dev,
        {
            "output_status_1": "active",
            "running_state_1": "heat",
            "system_status_water_232": "cool_water_flow_in_pipes",
        },
    )
    assert dev.action(dev.rooms[1]) == "cooling"


def test_new_descriptor_keeps_readings_and_drops_removed_rooms() -> None:
    dev = _dev("Icon2", "0x0210", (1, 2))
    decode_icon_state(dev, {"local_temperature_1": 20, "local_temperature_2": 21})
    dev.online = False
    fresh = _dev("Icon2", "0x0210", (2, 3))
    fresh.name = "renamed"
    update_icon_descriptor(dev, fresh)
    assert set(dev.rooms) == {2} and dev.rooms[2].temperature == 21.0
    assert dev.name == "renamed" and dev.online is False


# --- nothing else sees it ------------------------------------------------------------------


def test_no_command_can_be_built() -> None:
    assert not [n for n in dir(icon) if "encode" in n]
    assert "decode_icon_descriptor" in pydanfoss_cloud.__all__


class _Transport:
    def __init__(self) -> None:
        self.subs: list[Callable[[str, str], None]] = []
        self.sent: list[tuple[str, str]] = []

    def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
        self.sent.append((topic, payload))

    def subscribe(self, topic: str, callback: Callable[[str, str], None]) -> None:
        self.subs.append(callback)

    def inject(self, topic: str, payload: str) -> None:
        for callback in self.subs:
            callback(topic, payload)


def test_heads_sensors_and_relays_code_ignores_icon() -> None:
    icon2 = _entry("Icon2", "0x0210", (1, 2))
    assert classify_z2m_descriptor(icon2) is None
    assert decode_z2m_descriptor(icon2) is None
    tx = _Transport()
    coord = RoomCoordinator(
        tx, RoomStore(), source_prefix="zigbee2mqtt", base_topic="danfoss-rooms"
    )
    coord.start()
    tx.inject("zigbee2mqtt/bridge/devices", json.dumps([icon2]))
    tx.inject("zigbee2mqtt/floor", json.dumps({"output_status_1": "active"}))
    assert not coord._fleet
    assert not [topic for topic, _ in tx.sent if topic.endswith("/set")]
    for shadow in (RelayShadow(), Z2mRelayShadow([])):
        shadow.ingest("bridge/devices", json.dumps([icon2]), 0)
        assert not shadow._devices
