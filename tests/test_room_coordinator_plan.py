"""Idempotent ``room/apply-plan`` of the room coordinator (synthetic data only).

One request per room carries members, sensor, schedule, comfort/setback, preheat, settings and an
optional holiday (ha-danfoss-ally ``docs/migration-z2m-procedure.md`` §2, §3 prio 6). The
coordinator validates the whole plan before any write, applies only what differs in a fixed order,
answers per step, stops at the first failure, and never changes the arming.
"""

from __future__ import annotations

import copy
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from pydanfoss_cloud.bridge_daemon import _topic_matches
from pydanfoss_cloud.room_coordinator import RoomCoordinator
from pydanfoss_cloud.room_store import RoomStore

BASE = "danfoss-rooms"
ACTION = "room/apply-plan"
TZ = timezone(timedelta(hours=1))
NOW = datetime(2026, 12, 21, 10, 0, tzinfo=TZ)

PLAN: dict[str, Any] = {
    "room_id": "r1",
    "name": "Salle A",
    "members": ["0xA1", {"ieee": "0xA2", "z2m_name": "Salle A-2"}],
    "sensor": None,
    "schedule": {"days": ["mon", "tue", "thu", "fri"], "start": "08:30", "end": "17:30"},
    "comfort": 21,
    "setback": 14,
    "preheat": True,
    "settings": {"child_lock": True, "window_detection": True, "max_setpoint": 21},
    "holiday": {
        "holiday_id": "vacances-r1",
        "start": "2027-02-14T00:00:00+01:00",
        "end": "2027-03-01T00:00:00+01:00",
        "temperature": 5,
    },
}
FACTORY = {
    "max_heat_setpoint_limit": 35.0,
    "min_heat_setpoint_limit": 5.0,
    "keypad_lockout": "unlock",
    "window_open_feature": False,
    "programming_operation_mode": "setpoint",
}


class FakeTransport:
    """Records publishes; with ``echo`` a head reports back each ``/set`` it receives."""

    def __init__(self) -> None:
        self.published: list[tuple[str, str, bool]] = []
        self._subs: list[tuple[str, Any]] = []
        self.echo = True
        self.muted: set[str] = set()

    def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
        self.published.append((topic, payload, retain))
        if self.echo and topic.startswith("zigbee2mqtt/") and topic.endswith("/set"):
            body = {k: v for k, v in json.loads(payload).items() if k not in self.muted}
            if body:
                self.inject(topic.removesuffix("/set"), body)

    def subscribe(self, topic: str, callback: Any) -> None:
        self._subs.append((topic, callback))

    def inject(self, topic: str, payload: Any) -> None:
        text = payload if isinstance(payload, str) else json.dumps(payload)
        for sub, cb in self._subs:
            if _topic_matches(sub, topic):
                cb(topic, text)

    def all(self, topic: str) -> list[str]:
        return [p for t, p, _r in self.published if t == topic]

    def response(self) -> dict[str, Any]:
        found = self.all(f"{BASE}/bridge/response/{ACTION}")
        assert found, "no apply-plan response"
        return json.loads(found[-1])

    def sets(self) -> list[tuple[str, dict[str, Any]]]:
        return [
            (t, json.loads(p))
            for t, p, _r in self.published
            if t.startswith("zigbee2mqtt/") and t.endswith("/set")
        ]


def _start(
    store: RoomStore | None = None,
    *,
    armed: tuple[str, ...] = ("r1",),
    wall: datetime = NOW,
    **kw: Any,
) -> tuple[FakeTransport, RoomCoordinator, RoomStore]:
    store = store if store is not None else RoomStore()
    tx = FakeTransport()
    coord = RoomCoordinator(
        tx,
        store,
        armed_rooms=armed,
        setpoint_timeout_s=0.3,
        setpoint_retries=0,
        tick_interval_s=0.0,
        relay_shadow=False,
        wall_clock_fn=lambda: wall,
        **kw,
    )
    coord.start()
    devices = [
        {
            "friendly_name": friendly,
            "ieee_address": ieee,
            "definition": {"vendor": "Danfoss", "model": "014G2461"},
        }
        for friendly, ieee in (("head_a1", "0xA1"), ("head_a2", "0xA2"), ("head_b1", "0xB1"))
    ]
    tx.inject("zigbee2mqtt/bridge/devices", devices)
    for head in ("head_a1", "head_a2", "head_b1"):
        tx.inject(f"zigbee2mqtt/{head}", FACTORY)
    return tx, coord, store


def _apply(
    tx: FakeTransport, coord: RoomCoordinator, plan: dict[str, Any], txn: str, **extra: Any
) -> dict[str, Any]:
    tx.inject(f"{BASE}/bridge/request/{ACTION}", {"plan": plan, "transaction": txn, **extra})
    for thread in list(coord._jobs):  # noqa: SLF001
        thread.join(timeout=10.0)
    return tx.response()


def _steps(reply: dict[str, Any]) -> dict[str, str]:
    return {s["step"]: s["status"] for s in reply["steps"]}


# --- full plan, rerun, partial diff ------------------------------------------------------------


def test_full_plan_on_an_empty_room_then_rerun_does_nothing() -> None:
    tx, coord, store = _start()
    reply = _apply(tx, coord, PLAN, "r1-plan-1")
    assert reply["status"] == "ok"
    assert reply["job_status"] == "applied"
    assert _steps(reply) == {
        "room": "applied",
        "schedule": "applied",
        "settings": "applied",
        "holiday": "applied",
    }
    room = store.get("r1")
    assert room.members == ("0xA1", "0xA2")
    assert room.schedule is not None
    assert room.schedule["days"]["mon"] == [{"start": "08:30", "end": "17:30"}]
    assert room.schedule["days"]["wed"] == []  # all 7 days written
    assert room.desired["preheat"] is True
    assert room.desired["max_setpoint"] == 21.0
    assert store.get_holiday("vacances-r1").room_ids == ("r1",)
    heads = {t for t, _b in tx.sets()}
    assert heads == {"zigbee2mqtt/head_a1/set", "zigbee2mqtt/head_a2/set"}
    assert ("zigbee2mqtt/head_a1/set", {"programming_operation_mode": "schedule_with_preheat"}) in (
        tx.sets()
    )
    per_head = {s["step"]: s for s in reply["steps"]}["settings"]["heads"]
    assert {h["status"] for h in per_head} == {"applied"}

    # Same plan, new transaction (the dedup cache must not be what answers): nothing to do.
    sent = len(tx.sets())
    reply = _apply(tx, coord, PLAN, "r1-plan-2")
    assert reply["job_status"] == "applied"
    assert set(_steps(reply).values()) == {"skipped"}
    assert len(tx.sets()) == sent


def test_partial_diff_writes_only_the_settings() -> None:
    tx, coord, _store = _start()
    _apply(tx, coord, PLAN, "t1")
    tx.published.clear()
    plan = copy.deepcopy(PLAN)
    plan["settings"]["max_setpoint"] = 22
    reply = _apply(tx, coord, plan, "t2")
    assert _steps(reply) == {
        "room": "skipped",
        "schedule": "skipped",
        "settings": "applied",
        "holiday": "skipped",
    }
    assert {s["step"]: s for s in reply["steps"]}["settings"]["changes"] == {"max_setpoint": 22.0}
    assert {json.dumps(b, sort_keys=True) for _t, b in tx.sets()} == {
        json.dumps({"max_heat_setpoint_limit": 22.0})
    }


def test_site_template_fills_the_settings_the_plan_leaves_out() -> None:
    tx, coord, store = _start(default_room_settings={"min_setpoint": 7.0, "child_lock": False})
    plan = copy.deepcopy(PLAN)
    del plan["holiday"]
    _apply(tx, coord, plan, "t1")
    desired = store.get("r1").desired
    assert desired["min_setpoint"] == 7.0  # from the template
    assert desired["child_lock"] is True  # the plan wins
    assert store.get("r1").settings_pending is False  # the plan applied them, not the tick


# --- dry run, not armed, failure -----------------------------------------------------------------


def test_dry_run_writes_nothing(tmp_path: Path) -> None:
    path = tmp_path / "rooms.json"
    store = RoomStore(path)
    store.create("Autre", "zigbee2mqtt", members=["0xB1"], room_id="r2")
    before = path.read_text(encoding="utf-8")
    tx, coord, _store = _start(RoomStore(path).load())
    reply = _apply(tx, coord, PLAN, "t1", dry_run=True)
    assert reply["dry_run"] is True
    assert set(_steps(reply).values()) == {"planned"}
    assert {s["step"]: s for s in reply["steps"]}["room"]["changes"]["create"] is True
    assert path.read_text(encoding="utf-8") == before
    assert tx.sets() == []


def test_room_not_armed_is_stored_only() -> None:
    tx, coord, store = _start(armed=())
    reply = _apply(tx, coord, PLAN, "t1")
    assert reply["armed"] is False
    assert "not armed" in reply["warning"]
    assert _steps(reply) == {
        "room": "applied",
        "schedule": "skipped",
        "settings": "skipped",
        "holiday": "skipped",
    }
    assert all(s.get("reason") == "not_armed" for s in reply["steps"] if s["step"] != "room")
    assert store.get("r1").schedule is None
    assert store.holidays() == []
    assert store.armed_rooms() == frozenset()  # arming untouched
    assert tx.sets() == []


def test_stops_at_the_first_failed_step() -> None:
    tx, coord, store = _start()
    tx.muted = {"max_heat_setpoint_limit"}  # the heads never confirm the new bound
    reply = _apply(tx, coord, PLAN, "t1")
    assert reply["job_status"] == "failed"
    assert _steps(reply) == {
        "room": "applied",
        "schedule": "applied",
        "settings": "failed",
        "holiday": "not_run",
    }
    assert {s["step"]: s for s in reply["steps"]}["settings"]["job_status"] != "applied"
    assert store.holidays() == []


# --- validation before any write ---------------------------------------------------------------


def _bad(**changes: Any) -> dict[str, Any]:
    plan = copy.deepcopy(PLAN)
    for key, value in changes.items():
        if value is None:
            plan.pop(key, None)
        else:
            plan[key] = value
    return plan


@pytest.mark.parametrize(
    ("plan", "fragment"),
    [
        (_bad(members=["0xB1"]), "already belong"),
        (_bad(members=[]), "members"),
        (_bad(name=None), "name"),
        (_bad(comfort=40), "schedule"),
        (_bad(schedule={"days": ["mon"], "start": "25:00", "end": "26:00"}), "schedule"),
        (_bad(setback=None), "comfort and setback"),
        (_bad(settings={"max_setpoint": 40}), "settings"),
        (_bad(settings={"viewing_direction": True}), "settings"),
        (_bad(holiday={"holiday_id": "h", "end": "2027-03-01T00:00", "temperature": 5}), "start"),
        (_bad(holiday={"start": "2027-02-14T00:00", "end": "2027-03-01", "temperature": 5}), "id"),
        (_bad(per_head={"0xA1": {"trigger_time": "10:00"}}), "trigger_time"),
        (_bad(exercise={"day_of_week": "saturday"}), "exercise"),
    ],
)
def test_invalid_plan_writes_nothing(plan: dict[str, Any], fragment: str) -> None:
    store = RoomStore()
    store.create("Autre", "zigbee2mqtt", members=["0xB1"], room_id="r2")
    tx, coord, store = _start(store)
    reply = _apply(tx, coord, plan, "t1")
    assert reply["status"] == "error"
    assert fragment in reply["error"]
    assert [r.room_id for r in store.rooms()] == ["r2"]
    assert tx.sets() == []


def test_holiday_shared_with_another_room_is_refused() -> None:
    store = RoomStore()
    store.create("Autre", "zigbee2mqtt", members=["0xB1"], room_id="r2")
    store.upsert_holiday(
        holiday_id="vacances-r1",
        start="2027-02-14T00:00:00+01:00",
        end="2027-03-01T00:00:00+01:00",
        temperature=5,
        room_ids=["r2"],
    )
    tx, coord, store = _start(store)
    reply = _apply(tx, coord, PLAN, "t1")
    assert reply["status"] == "error"
    assert "also covers" in reply["error"]
    assert store.get_holiday("vacances-r1").room_ids == ("r2",)


# --- holiday already running -------------------------------------------------------------------


def test_rerun_during_an_active_holiday_writes_nothing() -> None:
    tx, coord, store = _start(enable_holidays=True)
    plan = copy.deepcopy(PLAN)
    plan["holiday"] = {
        "holiday_id": "vacances-r1",
        "start": "2026-12-20T00:00:00+01:00",
        "end": "2027-01-05T00:00:00+01:00",
        "temperature": 5,
    }
    reply = _apply(tx, coord, plan, "t1")
    assert reply["job_status"] == "applied"
    holiday_step = {s["step"]: s for s in reply["steps"]}["holiday"]
    assert holiday_step["active"] is True
    assert store.get("r1").desired["mode"] == "holiday"

    tx.published.clear()
    reply = _apply(tx, coord, plan, "t2")
    assert set(_steps(reply).values()) == {"skipped"}
    assert tx.sets() == []
    assert store.get("r1").desired["mode"] == "holiday"
