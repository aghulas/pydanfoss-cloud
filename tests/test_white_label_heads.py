"""Ally heads sold under another brand (Popp, Hive): decoded, never written."""

from __future__ import annotations

import json

import pytest
from test_room_coordinator import FakeTransport, _make

from pydanfoss_cloud import classify_z2m_descriptor, decode_z2m_descriptor, decode_z2m_state
from pydanfoss_cloud.decode import DanfossDevice
from pydanfoss_cloud.relay_shadow import RelayShadow
from pydanfoss_cloud.relay_z2m import Z2mRelayShadow
from pydanfoss_cloud.room_coordinator import RoomCoordinator
from pydanfoss_cloud.room_store import RoomStore


def _entry(vendor: str, model: str, ieee: str = "0xAAAA", name: str = "head") -> dict:
    return {
        "friendly_name": name,
        "ieee_address": ieee,
        "definition": {"vendor": vendor, "model": model, "description": "Radiator valve"},
    }


@pytest.mark.parametrize(
    ("vendor", "model", "ceiling"), [("Popp", "701721", 35.0), ("Hive", "UK7004240", 32.0)]
)
def test_white_label_head_is_decoded_and_read_only(vendor, model, ceiling) -> None:
    entry = _entry(vendor, model)
    assert classify_z2m_descriptor(entry) == "head"
    dev = decode_z2m_descriptor(entry)
    assert dev is not None
    assert (dev.is_head, dev.product_id, dev.vendor, dev.read_only) == (True, model, vendor, True)
    assert dev.white_label is not None
    assert dev.white_label.max_setpoint == ceiling
    decode_z2m_state(dev, {"local_temperature": 19.5, "occupied_heating_setpoint": 20})
    assert (dev.temperature, dev.setpoint) == (19.5, 20.0)


@pytest.mark.parametrize("model", ["014G2461", "014G2463"])
def test_danfoss_head_stays_writable(model) -> None:
    dev = decode_z2m_descriptor(_entry("Danfoss", model))
    assert dev is not None
    assert (dev.is_head, dev.vendor, dev.read_only) == (True, "Danfoss", False)


def test_cloud_head_and_other_categories_are_not_read_only() -> None:
    assert not DanfossDevice("1", "h", "head", product_id="03wvrwpv").read_only
    assert not DanfossDevice("1", "h", "head").read_only
    assert not DanfossDevice("1", "s", "sensor", product_id="701721").read_only


@pytest.mark.parametrize(
    ("vendor", "model"), [("Hive", "SLT6"), ("Popp", "009501"), ("X", "TRV001")]
)
def test_other_devices_of_these_brands_are_ignored(vendor, model) -> None:
    assert classify_z2m_descriptor(_entry(vendor, model)) is None


def test_generic_zigbee_model_id_alone_is_not_enough() -> None:
    """``TRV001`` is a name any maker can use: only Zigbee2MQTT's definition is trusted."""
    assert classify_z2m_descriptor({"ieee_address": "0x1", "model_id": "TRV001"}) is None


def _publish_fleet(tx: FakeTransport) -> None:
    tx.inject(
        "zigbee2mqtt/bridge/devices",
        [
            _entry("Danfoss", "014G2461", "0xAAAA", "ally"),
            _entry("Popp", "701721", "0xBBBB", "popp"),
        ],
    )
    for name in ("ally", "popp"):
        tx.inject(
            f"zigbee2mqtt/{name}", {"local_temperature": 20.0, "occupied_heating_setpoint": 19.0}
        )


def test_room_coordinator_keeps_white_label_heads_out() -> None:
    store = RoomStore()
    store.create("Mixed", "zigbee2mqtt", members=["0xAAAA", "0xBBBB"], room_id="r1")
    tx, coord = _make(store=store)
    coord.start()
    _publish_fleet(tx)
    assert [d.name for d in coord._members_of(("0xAAAA", "0xBBBB"))] == ["ally"]


def test_armed_room_never_writes_a_white_label_head() -> None:
    store = RoomStore()
    store.create("Mixed", "zigbee2mqtt", members=["0xAAAA", "0xBBBB"], room_id="r1")
    tx = FakeTransport()
    coord = RoomCoordinator(
        tx,
        store,
        source_prefix="zigbee2mqtt",
        base_topic="danfoss-rooms",
        armed_rooms=("r1",),
        setpoint_timeout_s=0.05,
        setpoint_retries=0,
    )
    coord.start()
    _publish_fleet(tx)
    requests = {
        "set-setpoint": {"setpoint": 21.0},
        "set-mode": {"mode": "manual", "setpoint": 21.0},
        "set-settings": {"child_lock": True},
        "set-comfort-setback": {"comfort": 21.0, "setback": 17.0},
    }
    for action, body in requests.items():
        tx.inject(f"danfoss-rooms/bridge/request/room/{action}", {"room_id": "r1", **body})
    for job in list(coord._jobs):
        job.join(5)
    sets = {t for t in tx.topics() if t.endswith("/set")}
    assert sets == {"zigbee2mqtt/ally/set"}
    reply = json.loads(tx.last("danfoss-rooms/bridge/response/room/set-setpoint"))
    unreachable = [h for h in reply["heads"] if h["status"] == "unreachable"]
    assert [h["address"].lower() for h in unreachable] == ["0xaaaa", "0xbbbb"]
    assert "not reported" in unreachable[1]["detail"]  # the ally head only never confirmed here


@pytest.mark.parametrize(
    ("model_id", "model"),
    [("TRV001", "UK7004240"), ("TRV003", "UK7004240"), ("eT093WRO", "701721")],
)
@pytest.mark.parametrize("generated", [False, True])
def test_head_without_its_definition_is_already_read_only(model_id, model, generated) -> None:
    """A Hive head names Danfoss as its maker: unfinished interview, or a generated definition."""
    definition = {"vendor": "Danfoss", "model": model_id, "description": "Automatically generated"}
    entry = {
        "friendly_name": "h",
        "ieee_address": "0x1",
        "manufacturer": "Danfoss",
        "model_id": model_id,
        "definition": definition if generated else None,
    }
    dev = decode_z2m_descriptor(entry)
    assert dev is not None
    assert (dev.is_head, dev.product_id, dev.read_only) == (True, model, True)


def test_danfoss_head_without_its_definition_does_not_change() -> None:
    dev = decode_z2m_descriptor(
        {"ieee_address": "0x1", "manufacturer": "Danfoss", "model_id": "eTRV0103"}
    )
    assert dev is not None
    assert (dev.is_head, dev.product_id, dev.read_only) == (True, "eTRV0103", False)


@pytest.mark.parametrize("shadow", [RelayShadow(), Z2mRelayShadow([])])
def test_relay_demand_leaves_white_label_heads_out(shadow) -> None:
    shadow._ingest_devices(
        json.dumps(
            [_entry("Danfoss", "014G2461", "0xAAAA"), _entry("Hive", "UK7004240", "0xBBBB", "h2")]
        )
    )
    assert [d.dev.id for d in shadow._devices.values()] == ["0xAAAA"]
