"""Schedule loss detection: signals, reads, verdicts (synthetic, no network)."""

from __future__ import annotations

import json
from typing import Any

from test_room_coordinator_stages import FakeTransport, _desc, _setup_two_head_room

from pydanfoss_cloud.room_coordinator import (
    DEFAULT_BASE_TOPIC,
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
)
from pydanfoss_cloud.write_job import Z2M_SCHEDULE_DAY_NAMES

TOPIC = f"{DEFAULT_BASE_TOPIC}/bridge/schedule_watch"
GET = "zigbee2mqtt/head_a/get"
START = "monday"  # first day asked: ``_setup`` leaves ``saturday`` in the cache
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


def _asked(tx: FakeTransport) -> list[tuple[str, str]]:
    """Every read sent: ``(topic, weekday)``."""
    out = []
    for topic, payload, _retain in tx.published:
        if topic.endswith("/get"):
            [(key, value)] = json.loads(payload).items()
            assert key.startswith("schedule_") and value == ""
            out.append((topic, key.removeprefix("schedule_")))
    return out


def _gets(tx: FakeTransport) -> list[str]:
    """Topics of the reads, the days of one head's read counted once."""
    asked = _asked(tx)
    return [t for i, (t, d) in enumerate(asked) if i == 0 or asked[i - 1][0] != t or d == START]


def _heads(tx: FakeTransport) -> dict[str, Any]:
    raw = tx.last(TOPIC)
    assert raw is not None
    return {h["name"]: h for h in json.loads(raw)["heads"].values()}


def _answer(tx: FakeTransport, coord, clock, transitions: list[dict[str, Any]]) -> None:
    """The head answers the seven days, each one once asked, then goes back to ``saturday``."""
    for _ in range(7):
        topic, day = _asked(tx)[-1]
        state = topic.removesuffix("/get")
        tx.inject(state, _week(day, transitions))
        _after(coord, clock, 1)
    tx.inject(state, _week("saturday", transitions))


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
    assert _asked(tx) == [(GET, "monday")]
    assert _heads(tx)["head_a"]["status"] == "pending"
    _answer(tx, coord, clock, [])
    head = _heads(tx)["head_a"]
    assert (head["status"], head["reason"], head["room_id"]) == ("lost", "clock_lost", "r1")
    assert len(head["empty_days"]) == 7
    assert tx.sets() == []


def test_schedule_present_clears() -> None:
    tx, coord, _store, clock = _setup()
    tx.inject(
        "zigbee2mqtt/bridge/event", {"type": "device_announce", "data": {"ieee_address": "0xA"}}
    )
    _after(coord, clock, SETTLE_S)
    _answer(tx, coord, clock, FULL)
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
    _answer(tx, coord, clock, FULL)
    assert _gets(tx) == [GET, "zigbee2mqtt/head_b/get"]


def test_days_are_asked_one_by_one_never_the_cached_one() -> None:
    tx, coord, _store, clock = _setup()
    # The cache already holds an empty monday: the same answer to monday would be invisible.
    tx.inject("zigbee2mqtt/head_a", {**CLOCK, **_week("monday", [])})
    _after(coord, clock, SETTLE_S)
    assert _asked(tx) == [(GET, "tuesday")]
    _after(coord, clock, 1)
    assert len(_asked(tx)) == 1  # no answer yet: the next day waits
    _answer(tx, coord, clock, [])
    days = [day for _topic, day in _asked(tx)]
    assert days == ["tuesday", "monday", "wednesday", "thursday", "friday", "saturday", "sunday"]
    assert len(_heads(tx)["head_a"]["empty_days"]) == 7


def test_partial_answer_and_vacation_day() -> None:
    """One weekday answered, then silence: the verdict rests on that day alone."""
    tx, coord, _store, clock = _setup()
    tx.inject("zigbee2mqtt/head_a", CLOCK)
    _after(coord, clock, SETTLE_S)
    tx.inject("zigbee2mqtt/head_a", _week("away_or_vacation", []))
    _after(coord, clock, 1)
    assert len(_asked(tx)) == 1  # not an answer about a weekday
    tx.inject("zigbee2mqtt/head_a", _week("monday", []))
    _after(coord, clock, 1)
    assert _asked(tx)[-1] == (GET, "tuesday")
    _after(coord, clock, ANSWER_TIMEOUT_S)
    head = _heads(tx)["head_a"]
    assert (head["status"], head["empty_days"]) == ("lost", ["monday"])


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
    _answer(tx, coord, clock, [])
    coord._publish_payload(coord._fleet[normalize_address("0xA")], {"weekly_schedule": {}})
    _after(coord, clock, 1)
    assert _heads(tx)["head_a"]["status"] == "lost"  # sending is not a proof
    _after(coord, clock, SETTLE_S)
    assert len(_gets(tx)) == 2
    _answer(tx, coord, clock, FULL)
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


def test_a_lost_head_needs_seven_answers_to_be_cleared() -> None:
    tx, coord, _store, clock = _setup()
    tx.inject("zigbee2mqtt/head_a", CLOCK)
    _after(coord, clock, SETTLE_S)
    _answer(tx, coord, clock, [])
    _after(coord, clock, RECHECK_S)
    for _ in range(MAX_ATTEMPTS):  # one day answers, six stay silent
        topic, day = _asked(tx)[-1]
        tx.inject(topic.removesuffix("/get"), _week(day, FULL))
        _after(coord, clock, 1)
        _after(coord, clock, ANSWER_TIMEOUT_S)
        assert _heads(tx)["head_a"]["status"] == "lost"
        _after(coord, clock, RETRY_S)
    _after(coord, clock, RECHECK_S)
    _answer(tx, coord, clock, FULL)
    assert _heads(tx) == {}


def test_restored_heads_no_longer_on_the_network_are_dropped() -> None:
    lost = {"status": "lost", "reason": "clock_lost", "since": "x", "empty_days": ["monday"]}
    view = {"heads": {normalize_address("0xA"): lost, normalize_address("0xDEAD"): lost}}
    # The view after the device list, then before it.
    tx, coord, _store, clock = _setup()
    tx.inject(TOPIC, view)
    _after(coord, clock, 1)
    assert list(json.loads(tx.last(TOPIC) or "")["heads"]) == [normalize_address("0xA")]

    tx, coord, _store, clock = _setup()
    devices = dict(coord._fleet)
    coord._fleet.clear()
    tx.inject(TOPIC, view)
    assert devices and len(coord._schedule_watch.view()) == 2
    tx.inject("zigbee2mqtt/bridge/devices", [])  # an empty list proves nothing
    assert len(coord._schedule_watch.view()) == 2
    tx.inject("zigbee2mqtt/bridge/devices", [_desc("head_a", "0xA"), _desc("head_b", "0xB")])
    assert list(coord._schedule_watch.view()) == [normalize_address("0xA")]


def test_a_late_broker_does_not_erase_the_saved_view() -> None:
    tx, coord, _store, clock = _setup()
    tx.connected = False
    _after(coord, clock, 10 * SCHEDULE_WATCH_RESTORE_S)
    tx.connected = True
    _after(coord, clock, 1)
    assert tx.last(TOPIC) is None  # connected: the retained view still has time to come
    lost = {"status": "lost", "reason": "clock_lost", "since": "x", "empty_days": ["monday"]}
    tx.inject(TOPIC, {"heads": {normalize_address("0xA"): lost}})
    _after(coord, clock, 1)
    assert _heads(tx)["head_a"]["status"] == "lost"

    tx, coord, _store, clock = _setup()  # nothing saved: published once the delay is over
    _after(coord, clock, 1)
    assert tx.last(TOPIC) is None
    _after(coord, clock, SCHEDULE_WATCH_RESTORE_S)
    assert _heads(tx) == {}
