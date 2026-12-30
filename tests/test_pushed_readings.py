"""Temperatures pushed by the heads and room sensors, and a ``Heat`` nothing else confirms."""

from __future__ import annotations

from typing import Any

import pytest
from test_bridge_reliability import _Clock, _daemon, _head, _Tx
from test_cloud_dp199 import b64, report_frame

from pydanfoss_cloud.cloud_dp199 import (
    PUSHED_DP_TTL_S,
    decode_pushed_dps,
    decode_pushed_sensor_dps,
)
from pydanfoss_cloud.decode import HEAT_CONTRADICTED_MARGIN_C, DanfossDevice, decode_device
from pydanfoss_cloud.z2m_contract import decode_z2m_state

# --- pushed temperature ------------------------------------------------------------------------


def _sensor(**dps: Any) -> DanfossDevice:
    return decode_device(
        {
            "devId": "sensor1",
            "name": "S1",
            "category": "wsdcg",
            "productId": "mxzo5rhf",
            "nodeId": "nodes",
            "isOnline": True,
            "dps": {"1": 180, "2": 500, "4": 80, **dps},
        }
    )


def test_head_temperature_is_in_hundredths() -> None:
    assert decode_pushed_dps({"24": 161, "169": 1617}) == {"temperature": 16.17}


@pytest.mark.parametrize("value", [None, True, "1617", -32768, 100000, float("nan")])
def test_an_impossible_temperature_is_left_out(value: Any) -> None:
    assert decode_pushed_dps({"169": value}) == {}
    assert decode_pushed_sensor_dps({"1": value}) == {}


def test_a_pushed_temperature_is_published_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    _Clock(monkeypatch)
    tx = _Tx()
    daemon = _daemon(tx, _head(1))
    daemon.apply_cloud_push("node1", {"169": 2134})
    assert tx.last("H1")["local_temperature"] == 21.34
    # The rooms are not sent again for each reading: theirs follows at the next poll.
    sent = len(tx.all("bridge/rooms"))
    daemon.apply_cloud_push("node1", {"169": 2140})
    assert len(tx.all("bridge/rooms")) == sent
    daemon.refresh_freshness()
    assert tx.last("bridge/rooms")[0]["temperature"] == 21.4


def test_a_pushed_temperature_outlives_the_delay_while_the_list_agrees(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock, tx = _Clock(monkeypatch), _Tx()
    daemon = _daemon(tx, _head(1))
    daemon.apply_cloud_push("node1", {"169": 2134})
    clock.now += 60
    daemon.publish_fleet([_head(1)])  # the late list still says 20.0
    assert tx.last("H1")["local_temperature"] == 21.34
    clock.now += PUSHED_DP_TTL_S
    daemon.publish_fleet([_head(1, **{"24": 213})])  # the same reading, in tenths
    assert tx.last("H1")["local_temperature"] == 21.34
    daemon.publish_fleet([_head(1, **{"24": 207})])
    assert tx.last("H1")["local_temperature"] == 20.7


def test_the_last_push_wins_whatever_its_form(monkeypatch: pytest.MonkeyPatch) -> None:
    clock, tx = _Clock(monkeypatch), _Tx()
    daemon = _daemon(tx, _head(1))
    frame = b64(report_frame(0x0201, [(0x0000, 0x29, 1950)]))
    daemon.apply_cloud_push("node1", {"169": 2134})
    clock.now += 1
    daemon.apply_cloud_push("node1", {"199": frame})
    assert tx.last("H1")["local_temperature"] == 19.5
    clock.now += 1
    daemon.apply_cloud_push("node1", {"169": 1960})
    assert tx.last("H1")["local_temperature"] == 19.6


def test_a_room_sensor_pushes_its_readings(monkeypatch: pytest.MonkeyPatch) -> None:
    clock, tx = _Clock(monkeypatch), _Tx()
    daemon = _daemon(tx, _head(1))
    daemon.publish_fleet([_head(1), _sensor()])
    # On a sensor, 169 / 3 are not its readings; on a head, 1 / 2 / 4 are not measures.
    assert daemon.apply_cloud_push("nodes", {"3": "Heat", "169": 2500}) is None
    daemon.apply_cloud_push("nodes", {"1": 175, "2": 574})
    assert tx.last("S1") == {"temperature": 17.5, "humidity": 57.4, "battery": 80.0}
    clock.now += PUSHED_DP_TTL_S + 1
    daemon.publish_fleet([_head(1), _sensor(**{"1": 175, "2": 510})])
    assert tx.last("S1") == {"temperature": 17.5, "humidity": 51.0, "battery": 80.0}
    assert daemon.apply_cloud_push("node1", {"1": 175, "4": 12}) is None


# --- covered radiator ----------------------------------------------------------------------------


def test_the_cloud_says_which_heads_are_covered(monkeypatch: pytest.MonkeyPatch) -> None:
    clock, tx = _Clock(monkeypatch), _Tx()
    daemon = _daemon(tx, _head(1, **{"159": True}))
    assert tx.last("H1")["radiator_covered"] is True
    daemon.publish_fleet([_head(1, **{"159": False})])
    assert tx.last("H1")["radiator_covered"] is False
    # The head's own answer wins, then the list again once it is old.
    frame = b64(report_frame(0x0201, [(0x4016, 0x10, 1)], manufacturer=0x1246))
    daemon.apply_cloud_push("node1", {"199": frame})
    assert tx.last("H1")["radiator_covered"] is True
    clock.now += PUSHED_DP_TTL_S + 1
    daemon.publish_fleet([_head(1, **{"159": False})])
    assert tx.last("H1")["radiator_covered"] is False
    daemon.publish_fleet([_head(1)])
    assert "radiator_covered" not in tx.last("H1")


# --- a Heat nothing else confirms ----------------------------------------------------------------

# The trial of 2026-12-30: covered mode, no external temperature, 5 °C asked in a room at 11.9 °C.
_FALSE_HEAT = {
    "3": "Heat",
    "24": 119,
    "123": False,
    "158": -8000,
    "159": True,
    "162": False,
    "170": 0,
    "171": 500,
}


def test_a_heat_everything_contradicts_is_not_heating() -> None:
    assert _head(1, **_FALSE_HEAT).heating is False


@pytest.mark.parametrize(
    "dps",
    [
        {"170": 1},  # the valve is open
        {"170": None},  # nothing known of the valve
        {"162": True},  # the head asks for heat
        {"162": None},
        {"24": None},
        {"171": 2100},  # about to heat: the valve opens later
        {"171": 1190 - int(HEAT_CONTRADICTED_MARGIN_C * 100) + 10},  # too close to tell
        {"158": 1340},  # regulates on an external temperature, not on its own
        {"158": None},
        {"123": True},  # preheating for the next setpoint
        {"123": None},
        {"159": False},  # only seen in covered-radiator mode
        {"159": None},
    ],
)
def test_any_doubt_leaves_the_heat_of_the_cloud(dps: dict[str, Any]) -> None:
    assert _head(1, **{**_FALSE_HEAT, **dps}).heating is True


def test_the_bridge_shows_a_false_heat_as_idle(monkeypatch: pytest.MonkeyPatch) -> None:
    _Clock(monkeypatch)
    tx = _Tx()
    daemon = _daemon(tx, _head(1, **{**_FALSE_HEAT, "3": "NoHeat"}))
    daemon.apply_cloud_push("node1", {"3": "Heat"})
    assert tx.last("H1")["running_state"] == "idle"
    assert tx.last("bridge/rooms")[0]["heating"] is False
    daemon.apply_cloud_push("node1", {"162": True, "170": 12})
    assert tx.last("H1")["running_state"] == "heat"
    assert tx.last("bridge/rooms")[0]["heating"] is True


@pytest.mark.parametrize(
    "push",
    [
        {"123": True},
        {"158": 1500},
        {"159": True, "199": b64(report_frame(0x0201, [(0x404F, 0x10, 1)], manufacturer=0x1246))},
        {"199": b64(report_frame(0x0201, [(0x4015, 0x29, 1500)], manufacturer=0x1246))},
    ],
)
def test_a_real_heat_pushed_before_the_list_follows(
    monkeypatch: pytest.MonkeyPatch, push: dict[str, Any]
) -> None:
    _Clock(monkeypatch)
    tx = _Tx()
    daemon = _daemon(tx, _head(1, **{**_FALSE_HEAT, "3": "NoHeat"}))
    daemon.apply_cloud_push("node1", push)
    daemon.apply_cloud_push("node1", {"3": "Heat"})
    assert tx.last("H1")["running_state"] == "heat"


def test_a_list_that_shows_heating_wins_over_an_older_push(monkeypatch: pytest.MonkeyPatch) -> None:
    clock, tx = _Clock(monkeypatch), _Tx()
    daemon = _daemon(tx, _head(1, **_FALSE_HEAT))
    daemon.apply_cloud_push("node1", {"162": False, "170": 0})
    clock.now += 600
    daemon.publish_fleet([_head(1, **{**_FALSE_HEAT, "162": True, "170": 40})])
    assert tx.last("H1")["running_state"] == "heat"


def test_a_zigbee2mqtt_head_is_never_second_guessed() -> None:
    dev = DanfossDevice(id="0x1", name="Z", category="head", online=True)
    decode_z2m_state(
        dev,
        {
            "running_state": "heat",
            "pi_heating_demand": 0,
            "heat_required": False,
            "local_temperature": 20,
            "occupied_heating_setpoint": 5,
        },
    )
    assert dev.heating is True
