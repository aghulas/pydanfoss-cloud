"""A head's adaptation run is not a heat demand (synthetic data: no real name or identifier).

On 24/12/2026 rooms held at 5 °C opened their valves to learn them and reported ``heat_required``:
the boiler relay would have been switched on for nothing. These tests pin when that demand is
discounted, and above all when it is not.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from pydanfoss_cloud.decode import DanfossDevice
from pydanfoss_cloud.relay_shadow import head_vote
from pydanfoss_cloud.relay_z2m import StoreRoom, Z2mRelayConfig, Z2mRelayShadow
from pydanfoss_cloud.room_view import build_heat_demand
from pydanfoss_cloud.z2m_contract import (
    ADAPTATION_TAIL_S,
    decode_z2m_state,
    is_adaptation_only,
)

ADAPTING: dict[str, Any] = {
    "adaptation_run_status": "in_progress",
    "heat_required": True,
    "running_state": "heat",
    "pi_heating_demand": 30,
    "local_temperature": 11.0,
    "occupied_heating_setpoint": 5,
    "preheat_status": False,
    "programming_operation_mode": "setpoint",
    "radiator_covered": False,
    "external_measured_room_sensor": -8000,
    "regulation_setpoint_offset": 0,
}


def _without(*keys: str) -> dict[str, Any]:
    return {k: v for k, v in ADAPTING.items() if k not in keys}


@pytest.mark.parametrize(
    "change",
    [
        {},
        {"adaptation_run_status": "lost_in_progress"},
        {"programming_operation_mode": "schedule", "preheat_status": None},
        {"adaptation_run_status": 1},  # raw bitmap (danfoss2mqtt)
        {"local_temperature": 7.0},  # exactly the margin
        {"local_temperature": 7.0, "regulation_setpoint_offset": -1.0},
        {"local_temperature": 9.5, "regulation_setpoint_offset": None},  # largest offset assumed
        {"radiator_covered": True, "external_measured_room_sensor": 1050},
    ],
)
def test_discounted(change: dict[str, Any]) -> None:
    assert is_adaptation_only({**ADAPTING, **change}) is True


@pytest.mark.parametrize(
    "change",
    [
        # Not adapting, or not readable as such.
        {"adaptation_run_status": "none"},
        {"adaptation_run_status": "found"},
        {"adaptation_run_status": "lost"},
        {"adaptation_run_status": 2},
        {"adaptation_run_status": True},
        {"adaptation_run_status": None},
        # A real demand during the run: below, at or near the setpoint.
        {"occupied_heating_setpoint": 20},
        {"occupied_heating_setpoint": 11},
        {"local_temperature": 6.9},
        {"local_temperature": 8.0, "regulation_setpoint_offset": 1.5},
        {"local_temperature": 9.4, "regulation_setpoint_offset": None},
        # Preheat: the active setpoint may still be the setback.
        {"preheat_status": True},
        {"preheat_status": None, "programming_operation_mode": "schedule_with_preheat"},
        # Not proof enough: Zigbee2MQTT configures no report for ``preheat_status``.
        {"preheat_status": False, "programming_operation_mode": "schedule_with_preheat"},
        {"programming_operation_mode": None},
        # The head's own sensor is not the room's.
        {"radiator_covered": True},
        {"external_measured_room_sensor": 600},
        # Values that cannot be trusted.
        {"local_temperature": None},
        {"local_temperature": "11"},
        {"local_temperature": 327.67},
        {"local_temperature": float("nan")},
        {"occupied_heating_setpoint": None},
        {"occupied_heating_setpoint": 0},
    ],
)
def test_demand_kept(change: dict[str, Any]) -> None:
    assert is_adaptation_only({**ADAPTING, **change}) is False


@pytest.mark.parametrize(
    "missing", ["adaptation_run_status", "local_temperature", "occupied_heating_setpoint"]
)
def test_demand_kept_when_a_value_is_missing(missing: str) -> None:
    assert is_adaptation_only(_without(missing)) is False


def test_partial_message_drops_an_earlier_discount() -> None:
    dev = DanfossDevice(id="0x1", name="h", category="head", online=True)
    assert decode_z2m_state(dev, ADAPTING).adaptation_only is True
    assert decode_z2m_state(dev, {"occupied_heating_setpoint": 20}).adaptation_only is False


def test_head_vote_never_unknown_because_of_an_adaptation() -> None:
    vote = {"online": True, "heat_required": True, "age_s": 10.0, "stale_s": 60.0}
    assert head_vote(**vote) is True  # type: ignore[arg-type]
    assert head_vote(**vote, adaptation_only=True) is False  # type: ignore[arg-type]
    stale = {**vote, "age_s": 61.0}
    assert head_vote(**stale, adaptation_only=True) is None  # type: ignore[arg-type]
    offline = {**vote, "online": False}
    assert head_vote(**offline, adaptation_only=True) == "offline"  # type: ignore[arg-type]


# --- relay on Zigbee2MQTT ------------------------------------------------------------------------

H1, H2 = "0x0000000000000001", "0x0000000000000002"
ROOMS = [StoreRoom("room_a", "Room A", (H1, H2))]


def _shadow() -> Z2mRelayShadow:
    sh = Z2mRelayShadow([Z2mRelayConfig("Relay Z", ("room_a",))])
    heads = [
        {
            "friendly_name": name,
            "ieee_address": ieee,
            "definition": {"vendor": "Danfoss", "model": "014G2461"},
        }
        for name, ieee in (("Head 1", H1), ("Head 2", H2))
    ]
    relay = {"friendly_name": "Relay Z", "ieee_address": "0x00000000000000aa"}
    sh.ingest("bridge/devices", json.dumps([relay, *heads]), 0)
    sh.ingest("Relay Z", json.dumps({"state": "OFF"}), 0)
    return sh


def _eval(sh: Z2mRelayShadow, now: float) -> tuple[dict[str, Any], dict[str, Any]]:
    relay = sh.evaluate_rooms(ROOMS, now, 1_766_300_000 + now)["relays"]["Relay Z"]
    return relay, relay["rooms"][0]


def test_relay_not_wanted_for_an_adaptation_run_alone() -> None:
    sh = _shadow()
    sh.ingest("Head 1", json.dumps(ADAPTING), 0)
    sh.ingest("Head 2", json.dumps({**ADAPTING, "heat_required": False}), 0)
    relay, room = _eval(sh, 0)
    assert relay["wanted"]["baseline"] is False and relay["wanted"]["drive"] is False
    assert relay["agree"] is True and relay["unknown_reason"] is None
    assert room["calling"] is False
    assert room["heads_calling"] == 0 and room["heads_unknown"] == 0
    assert room["heads_adaptation_only"] == 1  # the idle head is not "discounted"

    # The heating resumes during the same run: the setpoint goes up, the demand is real.
    sh.ingest("Head 1", json.dumps({**ADAPTING, "occupied_heating_setpoint": 20}), 10)
    relay, room = _eval(sh, 10)
    assert relay["wanted"]["baseline"] is True
    assert room["heads_calling"] == 1 and room["heads_adaptation_only"] == 0


def test_a_neighbour_really_calling_or_unknown_is_not_hidden() -> None:
    sh = _shadow()
    sh.ingest("Head 1", json.dumps(ADAPTING), 0)
    _relay, room = _eval(sh, 0)
    assert room["calling"] is None  # Head 2 never reported
    sh.ingest("Head 2", json.dumps({**ADAPTING, "adaptation_run_status": "found"}), 0)
    relay, room = _eval(sh, 1)
    assert relay["wanted"]["baseline"] is True
    assert room["heads_calling"] == 1 and room["heads_adaptation_only"] == 1


def test_reconnection_forgets_the_adaptation_too() -> None:
    sh = _shadow()
    for name in ("Head 1", "Head 2"):
        sh.ingest(name, json.dumps(ADAPTING), 0)
    sh.invalidate_inputs()
    _relay, room = _eval(sh, 1)
    assert room["calling"] is None and room["heads_adaptation_only"] == 0
    sh.ingest("Head 1", json.dumps({"heat_required": True}), 2)
    _relay, room = _eval(sh, 2)
    assert room["calling"] is True


# --- bridge/heat_demand --------------------------------------------------------------------------


def _dev(dev_id: str, payload: dict[str, Any], *, online: bool = True) -> DanfossDevice:
    dev = DanfossDevice(id=dev_id, name=dev_id, category="head", online=online)
    return decode_z2m_state(dev, payload)


def test_heat_demand_lists_discounted_rooms_with_the_reason() -> None:
    real = {**ADAPTING, "adaptation_run_status": "found"}
    idle = {
        **ADAPTING,
        "heat_required": False,
        "running_state": "idle",
        "pi_heating_demand": 0,
    }
    hd = build_heat_demand(
        {
            "adapting": [_dev("a1", ADAPTING), _dev("a2", ADAPTING), _dev("a3", idle)],
            "mixed": [_dev("b1", ADAPTING), _dev("b2", real)],
            "idle": [_dev("c1", idle)],
            "offline": [_dev("d1", ADAPTING, online=False)],
        },
        {"adapting": "Room A"},
        now=1000,
    )
    assert [r["group_id"] for r in hd["rooms_calling"]] == ["mixed"]
    assert hd["rooms_discounted"] == [
        {"group_id": "adapting", "name": "Room A", "heads": 2, "reason": "adaptation_run"},
        {"group_id": "mixed", "name": "mixed", "heads": 1, "reason": "adaptation_run"},
    ]
    assert hd["max_valve"] == 30.0  # still the measured opening


def test_heat_demand_not_calling_when_every_demand_is_discounted() -> None:
    hd = build_heat_demand({"r": [_dev("a", ADAPTING)]}, now=1000)
    assert hd["calling"] is False and hd["rooms_calling"] == []


# --- the demand left just after the run ----------------------------------------------------------
#
# A head reports the end of its run one or two reports before it drops ``heat_required``.

ENDED: dict[str, Any] = {**ADAPTING, "adaptation_run_status": "none"}
IDLE: dict[str, Any] = {
    **ENDED,
    "heat_required": False,
    "running_state": "idle",
    "pi_heating_demand": 0,
}


def _replay(*messages: tuple[float, dict[str, Any]]) -> list[bool]:
    """``adaptation_only`` after each ``(time, message)`` received by one head."""
    dev = DanfossDevice(id="a", name="a", category="head", online=True)
    return [decode_z2m_state(dev, msg, now=at).adaptation_only for at, msg in messages]


@pytest.mark.parametrize("status", ["none", "found", "lost", 0, 2])
def test_tail_of_a_run_is_discounted(status: object) -> None:
    ended = {**ENDED, "adaptation_run_status": status}
    # The clock may start at 0: a run seen then is seen all the same.
    assert _replay((0, ADAPTING), (60, ended), (120, ended), (180, ended)) == [True] * 4


def test_tail_is_bounded_and_never_renews_itself() -> None:
    last = ADAPTATION_TAIL_S
    assert _replay((0, ADAPTING), (last, ENDED), (last + 1, ENDED), (last + 2, ENDED)) == [
        True,
        True,
        False,
        False,
    ]


@pytest.mark.parametrize(
    "message",
    [
        IDLE,
        {**ENDED, "occupied_heating_setpoint": 20},
        {**ENDED, "programming_operation_mode": "schedule_with_preheat"},
        {**ENDED, "local_temperature": 6.0},
        {**ENDED, "adaptation_run_status": None},
        {"heat_required": True},
    ],
)
def test_tail_ended_early_does_not_come_back(message: dict[str, Any]) -> None:
    assert _replay((0, ADAPTING), (60, ENDED), (70, message), (80, ENDED)) == [
        True,
        True,
        False,
        False,
    ]


def test_no_tail_without_a_discounted_demand_during_the_run() -> None:
    warm = {**ADAPTING, "occupied_heating_setpoint": 20}
    assert _replay((0, warm), (60, ENDED)) == [False, False]
    quiet = {**ADAPTING, "heat_required": False}
    assert _replay((0, quiet), (60, ENDED)) == [True, False]
    assert _replay((0, ENDED)) == [False]


def test_no_tail_without_a_clock() -> None:
    dev = DanfossDevice(id="a", name="a", category="head", online=True)
    assert decode_z2m_state(dev, ADAPTING).adaptation_only is True
    assert decode_z2m_state(dev, ENDED).adaptation_only is False


def test_relay_not_wanted_during_the_tail() -> None:
    sh = _shadow()
    sh.ingest("Head 2", json.dumps(IDLE), 0)
    sh.ingest("Head 1", json.dumps(ADAPTING), 0)
    for at in (60, 120):
        sh.ingest("Head 1", json.dumps(ENDED), at)
        relay, room = _eval(sh, at)
        assert relay["wanted"]["baseline"] is False and relay["wanted"]["drive"] is False
        assert room["heads_calling"] == 0 and room["heads_adaptation_only"] == 1
    # The same demand, still there once the window is over, is a real one.
    sh.ingest("Head 1", json.dumps(ENDED), ADAPTATION_TAIL_S + 60)
    relay, room = _eval(sh, ADAPTATION_TAIL_S + 60)
    assert relay["wanted"]["baseline"] is True and room["heads_calling"] == 1


def test_reconnection_forgets_the_tail() -> None:
    sh = _shadow()
    sh.ingest("Head 1", json.dumps(ADAPTING), 0)
    sh.invalidate_inputs()
    sh.ingest("Head 1", json.dumps(ENDED), 60)
    _relay, room = _eval(sh, 60)
    assert room["heads_calling"] == 1
