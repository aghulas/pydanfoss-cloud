"""Weekly valve exercise as a room setting (synthetic data).

``trigger_time`` is text for Zigbee2MQTT: a number is written as "undefined" and silently disables
the exercise. These tests pin that no number ever leaves the coordinator, and that a head left
without an exercise shows as a drift.
"""

from __future__ import annotations

from typing import Any

import pytest

from pydanfoss_cloud.decode import DanfossDevice
from pydanfoss_cloud.room_control import ReconcileTracker
from pydanfoss_cloud.room_store import CoordinatorRoom
from pydanfoss_cloud.room_view import member_drift_keys
from pydanfoss_cloud.write_job import SettingsValidationError, validate_room_settings
from pydanfoss_cloud.z2m_contract import decode_z2m_state, encode_z2m_set_command

EXERCISE = {"exercise_day": "saturday", "exercise_time": "10:00"}


def _head(**state: Any) -> DanfossDevice:
    dev = DanfossDevice(id="0xA", name="head_a", category="head", online=True)
    return decode_z2m_state(dev, state)


def _room(**desired: Any) -> CoordinatorRoom:
    return CoordinatorRoom("r1", "Room A", "zigbee2mqtt", members=("0xA",), desired=desired)


def test_valid_settings() -> None:
    assert validate_room_settings(EXERCISE, []) == EXERCISE
    for time in ("00:00", "09:05", "23:59"):
        assert validate_room_settings({"exercise_time": time}, []) == {"exercise_time": time}


@pytest.mark.parametrize(
    "bad",
    [
        {"exercise_time": 600},
        {"exercise_time": 10.0},
        {"exercise_time": True},
        {"exercise_time": None},
        {"exercise_time": "600"},
        {"exercise_time": "9:05"},
        {"exercise_time": "24:00"},
        {"exercise_time": "10:60"},
        {"exercise_time": "10:00\n"},
        {"exercise_time": "10:00:00"},
        {"exercise_time": "undefined"},
        {"exercise_time": ""},
        {"exercise_day": 6},
        {"exercise_day": "Saturday"},
        {"exercise_day": "sat"},
        {"exercise_day": "away_or_vacation"},
        {"exercise_day": ["saturday"]},
    ],
)
def test_anything_else_is_refused(bad: dict[str, Any]) -> None:
    with pytest.raises(SettingsValidationError, match="exercise_"):
        validate_room_settings(bad, [])
    with pytest.raises(ValueError, match="exercise|empty"):
        encode_z2m_set_command(**bad)


def test_command_carries_text() -> None:
    assert encode_z2m_set_command(**EXERCISE) == {  # type: ignore[arg-type]
        "day_of_week": "saturday",
        "trigger_time": "10:00",
    }


@pytest.mark.parametrize("reported", ["undefined", 600, "", "11:00"])
def test_lost_or_wrong_time_is_a_drift_and_is_written_again(reported: Any) -> None:
    room = _room(**EXERCISE)
    dev = _head(day_of_week="saturday", trigger_time=reported)
    assert member_drift_keys(room, dev) == ["exercise_time"]
    writes = ReconcileTracker().evaluate_room(room, [dev], now=0.0)
    assert [p for _d, p in writes] == [{"trigger_time": "10:00"}]


def test_no_drift_when_matching_not_reported_or_not_wanted() -> None:
    assert member_drift_keys(_room(**EXERCISE), _head(day_of_week="saturday")) == []
    same = _head(day_of_week="saturday", trigger_time="10:00")
    assert member_drift_keys(_room(**EXERCISE), same) == []
    assert member_drift_keys(_room(child_lock=True), _head(trigger_time="undefined")) == []


def test_wrong_day_is_written_again() -> None:
    dev = _head(day_of_week="thursday", trigger_time="10:00")
    writes = ReconcileTracker().evaluate_room(_room(**EXERCISE), [dev], now=0.0)
    assert [p for _d, p in writes] == [{"day_of_week": "saturday"}]
