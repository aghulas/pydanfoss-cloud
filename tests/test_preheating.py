"""Preheating (DP 123) from the head to its state topic, its room and the Companion."""

from __future__ import annotations

import json
from typing import Any

import pytest

from pydanfoss_cloud.bridge_daemon import StandaloneDanfoss2MqttDaemon
from pydanfoss_cloud.decode import DanfossDevice, decode_device
from pydanfoss_cloud.descriptor import rooms_by_id
from pydanfoss_cloud.rooms import Room, aggregate_room
from pydanfoss_cloud.z2m_contract import (
    decode_z2m_descriptor,
    decode_z2m_state,
    encode_z2m_descriptor,
    encode_z2m_state,
)

ROOM = Room("grp1", "Room", "pid", "home1", ("head1", "head2"))


def _head(i: int = 1, *, online: bool = True, **dps: Any) -> DanfossDevice:
    return decode_device(
        {
            "devId": f"head{i}",
            "name": f"H{i}",
            "category": "wk",
            "productId": "03wvrwpv",
            "nodeId": f"node{i}",
            "isOnline": online,
            "dps": {"2": "leaving_home", "3": "Heat", "24": 180, "171": 1700, **dps},
        }
    )


@pytest.mark.parametrize("value", [True, False])
def test_bridge_to_companion(value: bool) -> None:
    dev = _head(**{"123": value})
    state = encode_z2m_state(dev)
    assert state["preheat_status"] is value
    seen = decode_z2m_descriptor(encode_z2m_descriptor(dev))
    assert seen is not None
    assert decode_z2m_state(seen, state).preheating is value
    # Not known any more: the earlier value does not stay.
    unknown = encode_z2m_state(_head())
    assert "preheat_status" not in unknown
    assert decode_z2m_state(seen, unknown).preheating is None


def test_a_native_zigbee2mqtt_head_is_not_read() -> None:
    seen = decode_z2m_descriptor(
        {
            "friendly_name": "H1",
            "ieee_address": "0x0000000000000001",
            "definition": {"vendor": "Danfoss", "model": "014G2461"},
        }
    )
    assert seen is not None
    assert decode_z2m_state(seen, {"preheat_status": True}).preheating is None


@pytest.mark.parametrize(
    ("heads", "expected"),
    [
        ([_head(1, **{"123": False}), _head(2, **{"123": True})], True),
        # One heats, the other says it preheats: no head does both.
        ([_head(1, **{"123": False}), _head(2, **{"3": "NoHeat", "123": True})], False),
        ([_head(1), _head(2, **{"123": False})], False),
        ([_head(1), _head(2)], None),
        ([_head(1), _head(2, online=False, **{"123": True})], None),
    ],
)
def test_room(heads: list[DanfossDevice], expected: bool | None) -> None:
    state = aggregate_room(ROOM, heads)
    assert state.preheating is expected
    assert rooms_by_id([state])["room-grp1"]["preheating"] is expected


def test_a_pushed_preheating_alone_updates_the_room() -> None:
    sent: list[tuple[str, str]] = []

    class _Tx:
        def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
            sent.append((topic, payload))

        def subscribe(self, topic: str, callback: Any) -> None:
            pass

    daemon = StandaloneDanfoss2MqttDaemon(_Tx())
    heads = [_head(1, **{"123": False}), _head(2, **{"123": False})]
    daemon.publish_fleet(heads, rooms=[aggregate_room(ROOM, heads)])
    daemon.apply_cloud_push("node1", {"123": True})
    rooms = [json.loads(p)[0] for t, p in sent if t == "danfoss2mqtt/bridge/rooms"]
    assert [(r["heating"], r["preheating"]) for r in rooms] == [(True, False), (True, True)]
    states = [json.loads(p) for t, p in sent if t == "danfoss2mqtt/H1"]
    assert [s["preheat_status"] for s in states] == [False, True]
