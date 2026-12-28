"""Check of the seven days after a schedule write, and ``schedule_<day>`` writes (synthetic)."""

from __future__ import annotations

import json
import threading
from typing import Any

import pytest
from test_room_coordinator_stages import _desc, _join
from test_schedule_watch import CLOCK, GET, _after, _asked, _gets, _heads, _setup, _week

from pydanfoss_cloud.room_coordinator import (
    SCHEDULE_WATCH_RESTORE_S,
    build_arg_parser,
    load_coordinator_config,
)
from pydanfoss_cloud.room_store import normalize_address
from pydanfoss_cloud.schedule_watch import (
    ANSWER_TIMEOUT_S,
    MAX_ATTEMPTS,
    RECHECK_S,
    RETRY_S,
    SETTLE_S,
    day_steps,
)
from pydanfoss_cloud.write_job import (
    Z2M_SCHEDULE_DAY_NAMES,
    build_z2m_schedule_payloads,
    day_write_payload,
)

WEEKDAYS = list(Z2M_SCHEDULE_DAY_NAMES.values())
BASE = [{"time": 0, "heating_setpoint": 17}]  # the stored week: no comfort slot
OTHER = [{"time": 0, "heating_setpoint": 17}, {"time": 360, "heating_setpoint": 21}]
HEAD = normalize_address("0xA")


def _verify_setup(**kw: Any):
    kw.setdefault("verify_schedule_writes", True)
    kw.setdefault("detect_schedule_loss", False)
    return _setup(**kw)


def _write(coord) -> None:
    """One day sent to head_a, as a schedule job does."""
    _, payloads = build_z2m_schedule_payloads({}, 21, 17)
    coord._publish_payload(coord._fleet[HEAD], payloads[0])


def _reply(tx, coord, clock, week: dict[str, list[dict[str, Any]]], silent: str = "") -> None:
    """The head answers each day asked with ``week`` (default BASE), except ``silent``."""
    for _ in range(7):
        topic, day = _asked(tx)[-1]
        if day == silent:
            _after(coord, clock, ANSWER_TIMEOUT_S)
            return
        tx.inject(topic.removesuffix("/get"), _week(day, week.get(day, BASE)))
        _after(coord, clock, 1)


def test_options_off_by_default() -> None:
    config = load_coordinator_config(build_arg_parser().parse_args([]))
    assert (config.verify_schedule_writes, config.schedule_day_writes) == (False, False)
    config = load_coordinator_config(
        build_arg_parser().parse_args(["--verify-schedule-writes", "--schedule-day-writes"])
    )
    assert (config.verify_schedule_writes, config.schedule_day_writes) == (True, True)
    for detect in (False, True):
        tx, coord, _store, clock = _verify_setup(
            verify_schedule_writes=False, detect_schedule_loss=detect
        )
        _write(coord)
        _after(coord, clock, SETTLE_S)
        assert _asked(tx) == []


def test_seven_matching_days_are_verified() -> None:
    tx, coord, _store, clock = _verify_setup()
    _write(coord)
    sent = tx.sets()
    _after(coord, clock, SCHEDULE_WATCH_RESTORE_S)
    assert _heads(tx)["head_a"]["status"] == "pending" and _asked(tx) == []
    _after(coord, clock, SETTLE_S)
    assert _asked(tx) == [(GET, "monday")]
    _reply(tx, coord, clock, {})
    head = _heads(tx)["head_a"]
    assert (head["status"], head["reason"]) == ("verified", "written")
    assert sorted(d for _t, d in _asked(tx)) == sorted(WEEKDAYS)
    _after(coord, clock, 2 * RECHECK_S)
    assert len(_asked(tx)) == 7  # not read again without a write
    assert tx.sets() == sent  # the check writes nothing
    _write(coord)
    _after(coord, clock, 1)
    assert _heads(tx)["head_a"]["status"] == "pending"


@pytest.mark.parametrize(("answer", "empty"), [(OTHER, []), ([], ["thursday"])])
def test_one_wrong_day_is_different(answer: list[dict[str, Any]], empty: list[str]) -> None:
    tx, coord, _store, clock = _verify_setup()
    _write(coord)
    _after(coord, clock, SETTLE_S)
    _reply(tx, coord, clock, {"thursday": answer})
    head = _heads(tx)["head_a"]
    assert (head["status"], head["different_days"]) == ("different", ["thursday"])
    assert head["empty_days"] == empty
    # Read again later: once right, the fault goes away.
    _after(coord, clock, RECHECK_S)
    _reply(tx, coord, clock, {})
    assert _heads(tx)["head_a"]["status"] == "verified"


def test_a_missing_or_unreadable_answer_is_never_verified() -> None:
    tx, coord, _store, clock = _verify_setup()
    _write(coord)
    _after(coord, clock, SETTLE_S)
    for _ in range(MAX_ATTEMPTS):
        tx.inject("zigbee2mqtt/head_a", _week("monday", [{"time": None}]))
        _reply(tx, coord, clock, {}, silent="friday")
        _after(coord, clock, RETRY_S)
    assert _heads(tx)["head_a"]["status"] == "unknown"


def test_a_new_write_during_the_read_starts_it_again() -> None:
    tx, coord, store, clock = _verify_setup()
    _write(coord)
    _after(coord, clock, SETTLE_S)
    tx.inject("zigbee2mqtt/head_a", _week("monday", BASE))
    store.set_schedule("r1", {"comfort": 21, "setback": 16, "days": {"mon": []}})
    _write(coord)
    _after(coord, clock, 1)
    assert len(_asked(tx)) == 1
    _after(coord, clock, SETTLE_S)
    _reply(tx, coord, clock, {})  # the head still holds the first schedule
    head = _heads(tx)["head_a"]
    assert (head["status"], head["different_days"]) == ("different", WEEKDAYS)


def test_verify_alone_ignores_restart_signals() -> None:
    tx, coord, _store, clock = _verify_setup()
    tx.inject("zigbee2mqtt/head_a", CLOCK)
    _after(coord, clock, SETTLE_S)
    assert _asked(tx) == [] and _heads(tx) == {}


def test_both_options_a_restart_after_a_verified_write_is_a_loss() -> None:
    tx, coord, _store, clock = _verify_setup(detect_schedule_loss=True)
    _write(coord)
    _after(coord, clock, SETTLE_S)
    _reply(tx, coord, clock, {})
    assert _heads(tx)["head_a"]["status"] == "verified"
    tx.inject("zigbee2mqtt/head_a", CLOCK)
    _after(coord, clock, SETTLE_S)
    _reply(tx, coord, clock, dict.fromkeys(WEEKDAYS, []))
    head = _heads(tx)["head_a"]
    assert (head["status"], head["reason"]) == ("lost", "clock_lost")


def test_a_whole_room_write_checks_each_head_in_turn() -> None:
    tx, coord, _store, clock = _verify_setup(setpoint_timeout_s=0.01, setpoint_retries=0)
    tx.inject(
        "danfoss-rooms/bridge/request/room/set-schedule",
        {"room_id": "r1", "days": {"mon": [{"start": "06:00", "end": "24:00"}]}},
    )
    tx.inject(
        "danfoss-rooms/bridge/request/room/set-schedule",
        {"room_id": "r1", "days": {"mon": [{"start": "06:00", "end": "22:00"}]}},
    )
    _join(coord)
    monday = [*OTHER, {"time": 1320, "heating_setpoint": 17}]
    _after(coord, clock, SETTLE_S)
    for _ in range(2):
        _reply(tx, coord, clock, {"monday": monday})
    assert sorted(_gets(tx)) == [GET, "zigbee2mqtt/head_b/get"]
    assert {h["status"] for h in _heads(tx).values()} == {"verified"}


def test_day_steps_compares_what_the_head_applies() -> None:
    sent = [
        {"transition_time": 0, "heat_setpoint": 17.0},
        {"transition_time": 480, "heat_setpoint": 21.0},
        {"transition_time": 720, "heat_setpoint": 17.0},
        {"transition_time": 720, "heat_setpoint": 21.0},  # two adjoining slots
    ]
    assert day_steps(sent) == ((0, 17.0), (480, 21.0))
    assert day_steps([]) == ()
    assert day_steps(None) is None and day_steps(["x"]) is None


def _with_days(friendly: str, ieee: str, access: int = 7) -> dict[str, Any]:
    entry = _desc(friendly, ieee)
    entry["definition"]["exposes"] = [
        {"type": "text", "property": f"schedule_{d}", "access": access} for d in WEEKDAYS
    ]
    return entry


def test_day_writes_only_where_exposed_and_enabled() -> None:
    _, payloads = build_z2m_schedule_payloads(
        {"mon": [{"start": "08:00", "end": "18:30"}]}, 21.5, 17
    )
    text = {"schedule_monday": "00:00/17 08:00/21.5 18:30/17"}
    assert day_write_payload(payloads[0]) == text
    assert day_write_payload({"child_lock": True}) == {"child_lock": True}

    for enabled in (False, True):
        tx, coord, _store, _clock = _verify_setup(schedule_day_writes=enabled)
        tx.inject(
            "zigbee2mqtt/bridge/devices",
            [_with_days("head_a", "0xA"), _with_days("head_b", "0xB", access=1)],
        )
        for dev in list(coord._fleet.values()):
            coord._publish_payload(dev, payloads[0])
        sent = {t: p for t, p in tx.sets()}
        assert sent["zigbee2mqtt/head_a/set"] == (text if enabled else payloads[0])
        assert sent["zigbee2mqtt/head_b/set"] == payloads[0]


def test_a_written_day_echoed_by_zigbee2mqtt_is_not_a_report() -> None:
    tx, coord, _store, _clock = _verify_setup(schedule_day_writes=True)
    tx.inject("zigbee2mqtt/head_a", {"schedule_monday": "00:00/9", **_week("tuesday", OTHER)})
    tx.inject("danfoss-rooms/bridge/request/room/get-schedule", {"room_id": "r1"})
    raw = tx.last("danfoss-rooms/bridge/response/room/get-schedule")
    assert raw is not None
    [reported] = [v for k, v in json.loads(raw)["reported_schedules"].items() if k == "0xA"]
    assert "mon" not in reported and reported["tue"] == "00:00/17 06:00/21"


def test_a_fault_in_the_watch_never_stops_the_relays(monkeypatch: pytest.MonkeyPatch) -> None:
    _tx, coord, _store, clock = _verify_setup()
    ticks: list[str] = []

    def _fault(_mono: float) -> None:
        raise RuntimeError("synthetic")

    monkeypatch.setattr(coord, "_tick_schedule_watch", _fault)
    monkeypatch.setattr(coord, "_tick_relays_z2m", lambda *_: ticks.append("relays"))
    _after(coord, clock, 1)
    _after(coord, clock, 1)
    assert ticks == ["relays", "relays"]


def test_no_read_while_a_room_is_being_written() -> None:
    """The store has the new schedule before the second head: comparing then would be wrong."""
    tx, coord, _store, clock = _verify_setup()
    _write(coord)
    _after(coord, clock, SETTLE_S)
    release, reached = threading.Event(), threading.Event()
    confirm = coord._wait_confirm

    def _slow(*args: Any, **kwargs: Any) -> tuple[str, str | None]:
        reached.set()
        assert release.wait(5)
        return "applied", None

    coord._wait_confirm = _slow  # type: ignore[method-assign]
    # head_b is still to be written; make it the one whose old schedule is being read.
    head_b = normalize_address("0xB")
    coord._schedule_watch.schedule_written(head_b, now=clock.mono - SETTLE_S, since="x")
    tx.inject(
        "danfoss-rooms/bridge/request/room/set-schedule",
        {"room_id": "r1", "days": {"mon": [{"start": "06:00", "end": "22:00"}]}},
    )
    assert reached.wait(5)
    asked = len(_asked(tx))
    _after(coord, clock, 1)
    _after(coord, clock, SETTLE_S)
    assert len(_asked(tx)) == asked
    assert {h["status"] for h in _heads(tx).values()} == {"pending"}
    release.set()
    _join(coord)
    coord._wait_confirm = confirm  # type: ignore[method-assign]
    _after(coord, clock, SETTLE_S)
    assert len(_asked(tx)) == asked + 1  # read again once the job is over


def test_an_odd_device_entry_does_not_lose_the_others() -> None:
    tx, coord, _store, _clock = _verify_setup(verify_schedule_writes=False)
    odd = _desc("head_a", "0xA")
    odd["definition"]["exposes"] = [{"property": ["x"], "access": 7}]
    tx.inject("zigbee2mqtt/bridge/devices", [odd, _desc("head_b", "0xB")])
    assert len(coord._fleet) == 2
