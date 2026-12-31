"""Editing a running holiday, and holidays that overlap on a room. Synthetic data only."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
from test_room_coordinator_arming import FakeClock, FakeTransport, _desc, _request, _start

from pydanfoss_cloud.room_coordinator import RoomCoordinator
from pydanfoss_cloud.room_store import RoomStore

TZ = timezone(timedelta(hours=1))
START = "2026-12-21T08:00:00+01:00"
END = "2026-12-24T18:00:00+01:00"
BACK = {"programming_operation_mode": "schedule"}


def _held(temperature: float) -> dict[str, Any]:
    return {
        "occupied_heating_setpoint_scheduled": temperature,
        "programming_operation_mode": "setpoint",
    }


def _set(tx: FakeTransport, **changes: Any) -> dict[str, Any]:
    payload = {
        "holiday_id": "h1",
        "start": START,
        "end": END,
        "temperature": 5.0,
        "room_ids": ["r1", "r2"],
        **changes,
    }
    return _request(tx, "holiday/set", payload)


def _setup(**kw: Any) -> tuple[FakeTransport, RoomCoordinator, RoomStore, FakeClock]:
    """Two one-head rooms, both on the running holiday ``h1`` at 5 °C."""
    store = RoomStore()
    store.create("Salle A", "zigbee2mqtt", members=["0xA1"], room_id="r1")
    store.create("Salle B", "zigbee2mqtt", members=["0xB1"], room_id="r2")
    clock = FakeClock()
    tx, coord = _start(store, armed=("r1", "r2"), clock=clock, **{"enable_holidays": True, **kw})
    _set(tx)
    tx.published.clear()
    return tx, coord, store, clock


def _confirm(tx: FakeTransport, coord: RoomCoordinator, clock: FakeClock) -> None:
    """Both heads are read back at the holiday setpoint."""
    for _ in range(2):
        for head in ("head_A1", "head_B1"):
            tx.inject(
                f"zigbee2mqtt/{head}",
                {"programming_operation_mode": "setpoint", "occupied_heating_setpoint": 5.0},
            )
        coord.tick()
        clock.mono += 10
    tx.published.clear()


def _sent(tx: FakeTransport) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = {}
    for topic, body in tx.sets():
        out.setdefault(topic.split("/")[1], []).append(body)
    tx.published.clear()
    return out


def test_new_temperature_is_sent_once_to_the_rooms_on_holiday() -> None:
    tx, coord, store, clock = _setup()
    assert _set(tx, temperature=8.0)["status"] == "ok"
    assert _sent(tx) == {"head_A1": [_held(8.0)], "head_B1": [_held(8.0)]}
    assert store.get("r1").desired["setpoint"] == 8.0
    coord.tick(wall_now=clock.wall)
    assert _sent(tx) == {}
    # The same edit again, or a later end, changes nothing on the heads.
    _set(tx, temperature=8.0, end="2026-12-26T18:00:00+01:00")
    assert _sent(tx) == {}
    assert store.get_holiday("h1").active is True


def test_new_temperature_leaves_alone_a_room_set_by_hand() -> None:
    tx, coord, store, clock = _setup()
    _confirm(tx, coord, clock)
    store.update_desired("r2", {"mode": "manual", "setpoint": 19.0})
    _set(tx, temperature=8.0)
    assert _sent(tx) == {"head_A1": [_held(8.0)]}
    assert store.get("r2").desired["setpoint"] == 19.0


def test_room_removed_from_a_running_holiday_goes_back_to_its_schedule() -> None:
    tx, coord, store, clock = _setup()
    _set(tx, room_ids=["r1"])
    assert _sent(tx) == {"head_B1": [BACK]}
    assert store.get("r2").desired["mode"] == "schedule"
    assert set(store.get_holiday("h1").saved_modes) == {"r1"}
    # The end edge only concerns the room still in it.
    clock.wall = datetime(2026, 12, 25, 10, 0, tzinfo=TZ)
    coord.tick(wall_now=clock.wall)
    assert _sent(tx) == {"head_A1": [BACK]}


def test_removed_room_set_by_hand_keeps_its_setpoint() -> None:
    tx, coord, store, clock = _setup()
    _confirm(tx, coord, clock)
    store.update_desired("r2", {"mode": "manual", "setpoint": 19.0})
    _set(tx, room_ids=["r1"])
    assert _sent(tx) == {}
    assert store.get("r2").desired["mode"] == "manual"


def test_start_moved_to_the_future_releases_the_rooms_until_then() -> None:
    tx, coord, store, clock = _setup()
    _set(tx, start="2026-12-22T08:00:00+01:00")
    assert _sent(tx) == {"head_A1": [BACK], "head_B1": [BACK]}
    hol = store.get_holiday("h1")
    assert (hol.active, hol.saved_modes) == (False, {})
    clock.wall = datetime(2026, 12, 22, 9, 0, tzinfo=TZ)
    coord.tick(wall_now=clock.wall)
    assert _sent(tx) == {"head_A1": [_held(5.0)], "head_B1": [_held(5.0)]}


def test_end_moved_to_the_past_ends_the_holiday() -> None:
    tx, _coord, store, _clock = _setup()
    _set(tx, end="2026-12-21T09:00:00+01:00", temperature=8.0)
    assert _sent(tx) == {"head_A1": [BACK], "head_B1": [BACK]}
    assert store.get_holiday("h1").active is False


def test_room_added_to_a_running_holiday_joins_it() -> None:
    tx, _coord, _store, _clock = _setup()
    _set(tx, room_ids=["r1"])
    tx.published.clear()
    _set(tx)
    assert _sent(tx) == {"head_B1": [_held(5.0)]}


def test_one_holiday_can_replace_several_without_heating_the_rooms() -> None:
    tx, coord, store, clock = _setup()
    _set(tx, holiday_id="all", name="All")
    assert _sent(tx) == {}  # same rooms, same temperature: nothing to send
    assert _request(tx, "holiday/cancel", {"holiday_id": "h1"})["status"] == "ok"
    assert _sent(tx) == {}
    assert store.get("r1").desired["mode"] == "holiday"
    clock.wall = datetime(2026, 12, 25, 10, 0, tzinfo=TZ)
    coord.tick(wall_now=clock.wall)
    assert _sent(tx) == {"head_A1": [BACK], "head_B1": [BACK]}


def test_leaving_one_of_two_holidays_applies_the_other_one() -> None:
    tx, coord, store, clock = _setup()
    _set(tx, holiday_id="h2", temperature=8.0, end="2026-12-22T18:00:00+01:00", room_ids=["r1"])
    assert _sent(tx) == {"head_A1": [_held(8.0)]}
    # End edge of the short one: the long one is still running.
    clock.wall = datetime(2026, 12, 23, 10, 0, tzinfo=TZ)
    coord.tick(wall_now=clock.wall)
    assert _sent(tx) == {"head_A1": [_held(5.0)]}
    assert store.get_holiday("h2").active is False
    assert store.get("r1").desired == {"mode": "holiday", "setpoint": 5.0}


def test_edit_refused_while_the_heads_are_not_reported() -> None:
    tx, _coord, store, _clock = _setup()
    tx.inject("zigbee2mqtt/bridge/devices", [_desc("head_A1", "0xA1")])  # r2's head is gone
    tx.published.clear()
    for changes in (
        {"temperature": 8.0},
        {"room_ids": ["r1"]},
        {"start": "2026-12-22T08:00:00+01:00"},
    ):
        reply = _set(tx, **changes)
        assert reply["status"] == "error"
        assert "r2" in reply["error"]
    hol = store.get_holiday("h1")
    assert (hol.temperature, hol.start, hol.room_ids) == (5.0, START, ("r1", "r2"))
    assert _sent(tx) == {}
    # A change that writes nothing to that room is accepted.
    assert _set(tx, end="2026-12-26T18:00:00+01:00")["status"] == "ok"


def test_ended_holiday_planned_again_starts_from_scratch() -> None:
    tx, coord, store, clock = _setup()
    clock.wall = datetime(2026, 12, 25, 10, 0, tzinfo=TZ)
    coord.tick(wall_now=clock.wall)
    tx.published.clear()
    _set(tx, start="2027-02-13T08:00:00+01:00", end="2027-02-20T08:00:00+01:00", room_ids=["r1"])
    assert store.get_holiday("h1").saved_modes == {}
    assert _sent(tx) == {}


@pytest.mark.parametrize("changes", [{"temperature": 8.0}, {"room_ids": ["r1"]}])
def test_edit_writes_nothing_when_holidays_are_off(changes: dict[str, Any]) -> None:
    store = RoomStore()
    store.create("Salle A", "zigbee2mqtt", members=["0xA1"], room_id="r1")
    store.create("Salle B", "zigbee2mqtt", members=["0xB1"], room_id="r2")
    tx, _coord = _start(store, armed=("r1", "r2"))
    _set(tx)
    assert _set(tx, **changes)["status"] == "ok"
    assert _sent(tx) == {}
