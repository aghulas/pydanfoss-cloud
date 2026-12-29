"""A Danfoss device of an unknown model is not a head, a sensor or a relay.

The descriptions are those of Zigbee2MQTT's own definitions (Icon, Icon2). None of this hardware was
at hand: synthetic entries only.
"""

from __future__ import annotations

import json
from collections.abc import Callable

import pytest

from pydanfoss_cloud import classify_z2m_descriptor, decode_z2m_descriptor
from pydanfoss_cloud.room_coordinator import RoomCoordinator
from pydanfoss_cloud.room_store import RoomStore

ICON = "Icon Main Controller with Zigbee Module, Room Thermostat"
ICON2 = "Icon2 Main Controller, Room Thermostat or Sensor"
GENERATED = "Automatically generated definition"


def _entry(model: str, model_id: str, description: str) -> dict:
    return {
        "ieee_address": "0xAAAA",
        "friendly_name": "unknown",
        "manufacturer": "Danfoss",
        "model_id": model_id,
        "definition": {"vendor": "Danfoss", "model": model, "description": description},
    }


UNKNOWN = [
    pytest.param(_entry("Icon", "0x0200", ICON), id="icon-controller"),
    pytest.param(_entry("Icon", "0x8030", ICON), id="icon-thermostat"),
    pytest.param(_entry("Icon2", "0x0210", ICON2), id="icon2-controller"),
    pytest.param(_entry("Icon2", "0x0042", ICON2), id="icon2-sensor"),
    pytest.param(_entry("NEW01", "NEW01", GENERATED), id="generated-definition"),
    pytest.param(_entry("NEW01", "NEW01", "Boiler relay unit"), id="relay-in-words-only"),
    pytest.param(_entry("NEW01", "NEW01", "Radiator valve"), id="head-in-words-only"),
]


@pytest.mark.parametrize("entry", UNKNOWN)
def test_unknown_danfoss_model_is_ignored(entry: dict) -> None:
    assert classify_z2m_descriptor(entry) is None
    assert decode_z2m_descriptor(entry) is None
    # Same thing while its interview is not finished.
    assert classify_z2m_descriptor({**entry, "definition": None}) is None


def test_danfoss_without_any_model_is_ignored() -> None:
    assert classify_z2m_descriptor({"ieee_address": "0x1", "manufacturer": "Danfoss"}) is None


@pytest.mark.parametrize("model_id", ["eTRV0100", "eTRV0101", "eTRV0103"])
def test_ally_head_is_known_by_its_zigbee_model(model_id: str) -> None:
    """Unfinished interview, generated definition, or a converter with a name of its own."""
    bare = {"ieee_address": "0x1", "manufacturer": "Danfoss", "model_id": model_id}
    for definition in (
        None,
        {"vendor": "Danfoss", "model": model_id, "description": GENERATED},
        {"vendor": "Danfoss", "model": "my-ally", "description": "mine"},
    ):
        dev = decode_z2m_descriptor({**bare, "definition": definition})
        assert dev is not None and dev.is_head and not dev.read_only
    # The id alone, from another maker, is not enough.
    assert classify_z2m_descriptor({**bare, "manufacturer": "X"}) is None


@pytest.mark.parametrize(
    ("model", "category"),
    [("014G2461", "head"), ("014G2463", "head"), ("014G2480", "sensor"), ("014G2479", "relay")],
)
def test_known_models_do_not_need_a_description(model: str, category: str) -> None:
    entry = {"ieee_address": "0x1", "definition": {"vendor": "Danfoss", "model": model}}
    assert classify_z2m_descriptor(entry) == category


def test_category_given_by_the_bridge_wins() -> None:
    """``danfoss2mqtt`` states the category itself, whatever the model."""
    entry = {**_entry("NEW01", "NEW01", GENERATED), "danfoss": {"category": "head"}}
    assert classify_z2m_descriptor(entry) == "head"


class _Transport:
    """Hands each message to every subscription: the coordinator sorts by topic."""

    def __init__(self) -> None:
        self._subs: list[Callable[[str, str], None]] = []

    def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
        pass

    def subscribe(self, topic: str, callback: Callable[[str, str], None]) -> None:
        self._subs.append(callback)

    def inject(self, topic: str, payload: str) -> None:
        for callback in self._subs:
            callback(topic, payload)


def test_room_coordinator_keeps_an_unknown_model_out_of_its_fleet() -> None:
    tx = _Transport()
    coord = RoomCoordinator(
        tx, RoomStore(), source_prefix="zigbee2mqtt", base_topic="danfoss-rooms"
    )
    coord.start()
    head = {
        "ieee_address": "0xBBBB",
        "friendly_name": "head",
        "definition": {"vendor": "Danfoss", "model": "014G2461"},
    }
    icon = _entry("Icon", "0x0200", ICON)
    tx.inject("zigbee2mqtt/bridge/devices", json.dumps([icon, head]))
    assert len(coord._fleet) == 1
    assert next(iter(coord._fleet.values())).name == "head"
