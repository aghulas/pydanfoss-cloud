"""Schedule loss detection: signals, reads, verdicts (synthetic, no network)."""

from __future__ import annotations

import json
from typing import Any

from test_room_coordinator_stages import FakeTransport, _desc, _setup_two_head_room

from pydanfoss_cloud.room_coordinator import (
    DEFAULT_BASE_TOPIC,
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
)
from pydanfoss_cloud.write_job import Z2M_SCHEDULE_DAY_NAMES

TOPIC = f"{DEFAULT_BASE_TOPIC}/bridge/schedule_watch"
GET = "zigbee2mqtt/head_a/get"
DAYS = ["sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday"]
FULL = [{"time": 0, "heating_setpoint": 17}, {"time": 480, "heating_setpoint": 21}]
CLOCK = {"system_status_code": "invalid_clock_information,low_battery"}


def _week(day: str, transitions: list[dict[str, Any]]) -> dict[str, Any]:
    return {"weekly_schedule": {"days": [day], "transitions": transitions}}


def _setup(**kw: Any):
    kw.setdefault("detect_schedule_loss", True)
    tx, coord, store, clock = _setup_two_head_room(sensor=None, **kw)
    store.set_schedule(
        "r1", {"comfort": 21, "setback": 17, "days": {d: [] for d in Z2M_SCHEDULE_DAY_NAMES}}
    )
    store.update_desired("r1", {"mode": "schedule"})
    for head in ("head_a", "head_b"):
        tx.inject(f"zigbee2mqtt/{head}/availability", {"state": "online"})
        tx.inject(f"zigbee2mqtt/{head}", {"system_status_code": "ok", **_week("saturday", FULL)})
    return tx, coord, store, clock


def _after(coord, clock, seconds: float) -> None:
    clock.mono += seconds
    coord.tick()


def _gets(tx: FakeTransport) -> list[str]:
    return [t for t, _p, _r in tx.published if t.endswith("/get")]


def _heads(tx: FakeTransport) -> dict[str, Any]:
    raw = tx.last(TOPIC)
    assert raw is not None
    return {h["name"]: h for h in json.loads(raw)["heads"].values()}


def _answer(tx: FakeTransport, transitions: list[dict[str, Any]], head: str = "head_a") -> None:
    for day in DAYS:
        tx.inject(f"zigbee2mqtt/{head}", _week(day, transitions))
    tx.inject(f"zigbee2mqtt/{head}", _week("away_or_vacation", []))


def test_off_by_default() -> None:
    tx, coord, _store, clock = _setup(detect_schedule_loss=False)
    tx.inject("zigbee2mqtt/head_a", CLOCK)
    _after(coord, clock, SETTLE_S)
    assert _gets(tx) == [] and tx.last(TOPIC) is None
    assert load_coordinator_config(build_arg_parser().parse_args([])).detect_schedule_loss is False
    args = build_arg_parser().parse_args(["--detect-schedule-loss"])
    assert load_coordinator_config(args).detect_schedule_loss is True


def test_empty_week_is_lost_and_nothing_is_written() -> None:
    tx, coord, _store, clock = _setup()
    tx.inject("zigbee2mqtt/head_a", CLOCK)
    _after(coord, clock, 1)
    assert _gets(tx) == []  # the clock gets time to be set
    _after(coord, clock, SETTLE_S)
    assert _gets(tx) == [GET]
    assert json.loads(tx.last(GET) or "") == {"weekly_schedule": ""}
    assert _heads(tx)["head_a"]["status"] == "pending"
    _answer(tx, [])
    _after(coord, clock, 1)
    head = _heads(tx)["head_a"]
    assert (head["status"], head["reason"], head["room_id"]) == ("lost", "clock_lost", "r1")
    assert len(head["empty_days"]) == 7
    assert tx.sets() == []


def test_schedule_present_clears_and_vacation_day_does_not_count() -> None:
    tx, coord, _store, clock = _setup()
    tx.inject(
        "zigbee2mqtt/bridge/event", {"type": "device_announce", "data": {"ieee_address": "0xA"}}
    )
    _after(coord, clock, SETTLE_S)
    _answer(tx, FULL)
    _after(coord, clock, 1)
    assert _heads(tx) == {}
    # Another announce soon after is ignored, a lost clock is not.
    tx.inject(
        "zigbee2mqtt/bridge/event", {"type": "device_announce", "data": {"ieee_address": "0xA"}}
    )
    _after(coord, clock, SETTLE_S)
    assert len(_gets(tx)) == 1
    tx.inject("zigbee2mqtt/head_a", CLOCK)
    _after(coord, clock, SETTLE_S)
    assert len(_gets(tx)) == 2


def test_cached_week_proves_nothing() -> None:
    """Zigbee2MQTT repeats its cache: without a change the verdict is unknown, never present."""
    tx, coord, _store, clock = _setup()
    tx.inject("zigbee2mqtt/head_a", CLOCK)
    _after(coord, clock, SETTLE_S)
    for _ in range(MAX_ATTEMPTS):
        tx.inject("zigbee2mqtt/head_a", {**CLOCK, **_week("saturday", FULL)})
        _after(coord, clock, ANSWER_TIMEOUT_S)
        _after(coord, clock, RETRY_S)
    assert len(_gets(tx)) == MAX_ATTEMPTS
    assert _heads(tx)["head_a"]["status"] == "unknown"
    _after(coord, clock, RECHECK_S)
    assert len(_gets(tx)) == MAX_ATTEMPTS + 1


def test_one_head_at_a_time() -> None:
    tx, coord, _store, clock = _setup()
    for head in ("head_a", "head_b"):
        tx.inject(f"zigbee2mqtt/{head}", CLOCK)
    _after(coord, clock, SETTLE_S)
    _after(coord, clock, 1)
    assert len(_gets(tx)) == 1
    _answer(tx, FULL)
    _after(coord, clock, 1)
    assert _gets(tx) == [GET, "zigbee2mqtt/head_b/get"]


def test_waits_for_schedule_mode_armed_room_and_online_head() -> None:
    tx, coord, store, clock = _setup()
    store.update_desired("r1", {"mode": "holiday"})
    tx.inject("zigbee2mqtt/head_a", CLOCK)
    _after(coord, clock, SETTLE_S)
    assert _gets(tx) == [] and _heads(tx)["head_a"]["status"] == "pending"
    store.update_desired("r1", {"mode": "schedule"})
    tx.inject("zigbee2mqtt/head_a/availability", {"state": "offline"})
    _after(coord, clock, 1)
    assert _gets(tx) == []
    tx.inject("zigbee2mqtt/head_a/availability", {"state": "online"})
    _after(coord, clock, 1)
    assert _gets(tx) == [GET]

    tx2, coord2, _s, clock2 = _setup(armed=())
    tx2.inject("zigbee2mqtt/head_a", CLOCK)
    _after(coord2, clock2, SETTLE_S)
    assert _gets(tx2) == []


def test_back_online_is_a_signal() -> None:
    tx, coord, _store, clock = _setup()
    tx.inject("zigbee2mqtt/head_a/availability", {"state": "offline"})
    tx.inject("zigbee2mqtt/head_a/availability", {"state": "online"})
    _after(coord, clock, SETTLE_S)
    assert _gets(tx) == [GET]


def test_lost_head_is_read_again_after_a_schedule_write() -> None:
    tx, coord, _store, clock = _setup()
    tx.inject("zigbee2mqtt/head_a", CLOCK)
    _after(coord, clock, SETTLE_S)
    _answer(tx, [])
    _after(coord, clock, 1)
    coord._publish_payload(coord._fleet[normalize_address("0xA")], {"weekly_schedule": {}})
    _after(coord, clock, 1)
    assert _heads(tx)["head_a"]["status"] == "lost"  # sending is not a proof
    _after(coord, clock, SETTLE_S)
    assert len(_gets(tx)) == 2
    _answer(tx, FULL)
    _after(coord, clock, 1)
    assert _heads(tx) == {}


def test_silence_keeps_a_proven_loss_across_a_restart() -> None:
    tx, coord, _store, clock = _setup()
    lost = {"status": "lost", "reason": "clock_lost", "since": "x", "empty_days": ["monday"]}
    tx.inject(
        TOPIC,
        {"heads": {normalize_address("0xA"): lost, normalize_address("0xB"): {"status": "no"}}},
    )
    tx.inject(TOPIC, {"heads": {}})  # an echo of our own publication changes nothing
    _after(coord, clock, SETTLE_S)
    for _ in range(MAX_ATTEMPTS):
        _after(coord, clock, ANSWER_TIMEOUT_S)
        _after(coord, clock, RETRY_S)
    heads = _heads(tx)
    assert list(heads) == ["head_a"]
    assert (heads["head_a"]["status"], heads["head_a"]["since"]) == ("lost", "x")


def test_head_that_left_is_forgotten() -> None:
    tx, coord, _store, clock = _setup()
    tx.inject("zigbee2mqtt/head_a", CLOCK)
    tx.inject("zigbee2mqtt/bridge/devices", [_desc("head_b", "0xB")])
    _after(coord, clock, SETTLE_S)
    assert _gets(tx) == [] and _heads(tx) == {}
