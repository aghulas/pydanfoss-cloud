"""Bounded room holds (``docs/room-hold.md``): simulated heads only, no network, no site data."""

from __future__ import annotations

import json
import random
import threading
import time
import types
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from pydanfoss_cloud import room_coordinator
from pydanfoss_cloud.bridge_daemon import _topic_matches
from pydanfoss_cloud.room_coordinator import (
    RoomCoordinator,
    _ReconnectCountingTransport,
    build_arg_parser,
    load_coordinator_config,
)
from pydanfoss_cloud.room_hold import return_first
from pydanfoss_cloud.room_store import RoomStore

TZ = timezone(timedelta(hours=1))
START = datetime(2027, 1, 12, 14, 0, tzinfo=TZ)  # a Tuesday
DAYS = {
    d: [{"start": "07:00", "end": "17:00"}] for d in ("mon", "tue", "wed", "thu", "fri", "sat")
} | {"sun": []}


class Head:
    """A thermostat behind Zigbee2MQTT, with what Zigbee2MQTT believes about it (``cache``)."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.mode = "schedule"
        self.setpoint = 19.0
        self.reachable = True
        self.lose_writes = False
        self.lying_echo = False  # a lost write is still shown as done
        self.cache = {"programming_operation_mode": "schedule", "occupied_heating_setpoint": 19.0}
        self.poses = 0
        self.turned = False  # by hand, since the last write it took
        self.ignore_setpoint = False

    def real(self) -> dict[str, Any]:
        return {
            "programming_operation_mode": self.mode,
            "occupied_heating_setpoint": self.setpoint,
        }


class Site:
    """Broker + heads + clock + a coordinator that can be restarted from its file."""

    def __init__(self, path: Path, heads: int = 2, rooms: int = 1, **options: Any) -> None:
        self.path = path / "rooms.json"
        self.now = 1000.0
        self.wall = START
        self.options: dict[str, Any] = {"enable_holds": True, **options}
        self.rooms = [f"r{i}" for i in range(1, rooms + 1)]
        self.armed = tuple(self.rooms)
        self.heads: dict[str, Head] = {}
        store = RoomStore(self.path)
        for room in self.rooms:
            names = [f"{room}h{i}" for i in range(heads)]
            self.heads.update({n: Head(n) for n in names})
            store.create(room, "zigbee2mqtt", members=[f"0x{n}" for n in names], room_id=room)
            store.set_schedule(room, {"comfort": 19.0, "setback": 16.0, "days": DAYS})
            store.update_desired(room, {"mode": "schedule", "comfort": 19.0, "setback": 16.0})
        self.availability_first = False
        self.connected = True
        self.published: list[tuple[str, dict[str, Any]]] = []
        self.pending: list[tuple[str, dict[str, Any]]] = []
        self.boot()

    # transport
    def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
        body = json.loads(payload) if payload[:1] in "{[" else payload
        self.published.append((topic, body))
        if topic.startswith("zigbee2mqtt/"):
            self.pending.append((topic, body))

    def subscribe(self, topic: str, callback: Any) -> None:
        self.subs.append((topic, callback))

    def inject(self, topic: str, payload: Any) -> None:
        for sub, callback in list(self.subs):
            if _topic_matches(sub, topic):
                callback(topic, json.dumps(payload))

    # life cycle
    def boot(self) -> None:
        self.subs: list[tuple[str, Any]] = []
        self.pending.clear()
        self.store = RoomStore(self.path).load()
        self.coord = RoomCoordinator(
            self,
            self.store,
            armed_rooms=self.armed,
            tick_interval_s=0.0,
            monotonic_fn=lambda: self.now,
            wall_clock_fn=lambda: self.wall,
            **{"setpoint_timeout_s": 0.005, "setpoint_retries": 0, **self.options},
        )
        self.coord.start()
        if self.availability_first:
            for head in self.heads.values():
                self.online(head, head.reachable)
        self.inject("zigbee2mqtt/bridge/devices", self.device_list())
        for head in self.heads.values():
            if not self.availability_first:
                self.online(head, head.reachable)  # retained by Zigbee2MQTT
            self.report(head)

    def device_list(self) -> list[dict[str, Any]]:
        return [
            {
                "friendly_name": h.name,
                "ieee_address": f"0x{h.name}",
                "definition": {"vendor": "Danfoss", "model": "014G2461"},
            }
            for h in self.heads.values()
        ]

    def report(self, head: Head) -> None:
        self.inject(f"zigbee2mqtt/{head.name}", {"local_temperature": 18.0, **head.cache})

    def online(self, head: Head, value: bool) -> None:
        head.reachable = value
        self.inject(
            f"zigbee2mqtt/{head.name}/availability", {"state": "online" if value else "offline"}
        )

    def radio(self) -> None:
        """Zigbee2MQTT handles what the coordinator published."""
        while self.pending:
            topic, body = self.pending.pop(0)
            _, name, verb = topic.split("/")
            head = self.heads[name]
            if verb == "get":
                if head.reachable:
                    head.cache = head.real()
                    self.report(head)
                continue
            if body.get("programming_operation_mode") == "setpoint":
                head.poses += 1
            sets = {
                k.removesuffix("_scheduled"): v for k, v in body.items() if k != "weekly_schedule"
            }
            if head.reachable and not head.lose_writes:
                head.mode = sets.get("programming_operation_mode", head.mode)
                if not head.ignore_setpoint:
                    head.setpoint = sets.get("occupied_heating_setpoint", head.setpoint)
                if "occupied_heating_setpoint" in sets:
                    head.turned = False
                head.cache = head.real()
                self.report(head)
            elif head.reachable and head.lying_echo:
                head.cache = {**head.cache, **sets}
                self.report(head)

    def step(self, seconds: float = 15.0) -> None:
        self.now += seconds
        self.wall += timedelta(seconds=seconds)
        self.coord.tick()
        self.radio()

    def run(self, minutes: float) -> None:
        for _ in range(int(minutes * 4)):
            self.step()

    # requests
    def ask(self, action: str, **payload: Any) -> dict[str, Any]:
        self.inject(f"danfoss-rooms/bridge/request/{action}", payload)
        for thread in list(self.coord._jobs):
            thread.join(timeout=5)
        reply = next(
            b for t, b in reversed(self.published) if t == f"danfoss-rooms/bridge/response/{action}"
        )
        self.radio()
        return reply

    def hold(self, hold_id: str = "h1", hours: float = 2, **over: Any) -> dict[str, Any]:
        end = (START + timedelta(hours=hours)).isoformat()
        return self.ask(
            "room/hold",
            **{"hold_id": hold_id, "room_id": "r1", "setpoint": 21.0, "end": end, **over},
        )

    def last(self, topic: str) -> Any:
        return next(
            (b for t, b in reversed(self.published) if t == f"danfoss-rooms/bridge/{topic}"), None
        )

    def view(self, hold_id: str = "h1") -> dict[str, Any]:
        return self.last("holds")[hold_id]

    def states(self) -> list[tuple[str, float]]:
        return [(h.mode, h.setpoint) for h in self.heads.values()]

    def sets(self) -> list[tuple[str, dict[str, Any]]]:
        return [(t, b) for t, b in self.published if t.endswith("/set")]


# --- the nominal life ---------------------------------------------------------------------------


def test_hold_then_return_with_the_schedule(tmp_path: Path) -> None:
    site = Site(tmp_path)
    assert site.hold()["status"] == "ok"
    assert site.states() == [("setpoint", 21.0)] * 2
    site.run(1)
    assert [h["state"] for h in site.view()["heads"]] == ["held", "held"]
    room = site.last("rooms")[0]
    assert room["hold_id"] == "h1"
    assert room["drift"] == []  # a requested difference is not a drift
    assert room["desired"]["mode"] == "schedule"  # what must apply underneath is untouched

    site.published.clear()
    site.run(118)
    assert site.sets() == []  # nothing is repeated while the heads hold
    site.run(5)
    assert site.states() == [("schedule", 19.0)] * 2
    view = site.view()
    assert (view["state"], view["reason"], view["overdue"]) == ("closed", "end", False)
    per_head = [b for t, b in site.sets() if "r1h0" in t]
    assert len(per_head) == 8  # seven days, then the mode, once
    assert per_head[-1]["programming_operation_mode"] == "schedule"


def test_option_keeps_the_schedule_out_of_the_return(tmp_path: Path) -> None:
    site = Site(tmp_path, mode_change_keeps_schedule=True)
    site.hold()
    site.published.clear()
    site.run(125)
    assert len(site.sets()) == 2
    assert site.view()["state"] == "closed"


# --- refusals -----------------------------------------------------------------------------------


def test_closed_by_default_and_silent(tmp_path: Path) -> None:
    site = Site(tmp_path, enable_holds=False)
    assert site.hold()["status"] == "closed"
    site.run(1)
    assert site.last("holds") is None
    assert "hold_id" not in site.last("rooms")[0]
    assert "holds" not in json.loads(site.path.read_text())
    assert site.sets() == []


@pytest.mark.parametrize(
    "bad",
    [
        {"end": (START - timedelta(minutes=1)).isoformat()},
        {"end": (START + timedelta(hours=13)).isoformat()},
        {"end": "2027-01-12T16:00:00"},
        {"end": "tomorrow"},
        {"end": None},
        {"setpoint": 21.2},
        {"setpoint": 40.0},
        {"setpoint": True},
        {"setpoint": float("nan")},
        {"room_id": "nope"},
        {"hold_id": ""},
    ],
)
def test_bad_requests_store_and_write_nothing(tmp_path: Path, bad: dict[str, Any]) -> None:
    site = Site(tmp_path)
    assert site.hold(**bad)["status"] == "error"
    site.run(1)
    assert site.sets() == [] and site.store.holds() == []


def test_refused_when_the_room_is_not_ready(tmp_path: Path) -> None:
    site = Site(tmp_path)
    head = site.heads["r1h0"]
    site.online(head, False)
    assert "offline" in site.hold()["error"]
    site.online(head, True)
    head.cache["programming_operation_mode"] = "setpoint"  # set by hand in Zigbee2MQTT
    site.report(head)
    assert "on schedule" in site.hold()["error"]
    head.cache["programming_operation_mode"] = "schedule"
    site.report(head)
    site.inject(f"zigbee2mqtt/{head.name}", {"max_heat_setpoint_limit": 20.0})
    assert site.hold()["status"] == "error"
    site.inject(f"zigbee2mqtt/{head.name}", {"max_heat_setpoint_limit": 30.0})
    site.store.update_desired("r1", {"mode": "pause"})
    assert "pause" in site.hold()["error"]
    site.store.update_desired("r1", {"mode": "schedule"})
    site.store.set_schedule("r1", None)
    assert "no schedule" in site.hold()["error"]
    site.store.set_schedule("r1", {"comfort": 19.0, "setback": 16.0, "days": DAYS})
    assert site.sets() == []
    assert site.hold()["status"] == "ok"
    assert "open hold" in site.hold("h2")["error"]


def test_refused_when_the_room_is_not_armed(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.armed = ()
    site.boot()
    assert site.hold()["status"] == "closed"


def test_refused_when_the_disk_is_full(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    site = Site(tmp_path)

    def _full() -> None:
        raise OSError("no space left")

    monkeypatch.setattr(site.store, "save", _full)
    assert "cannot be stored" in site.hold()["error"]
    site.run(1)
    assert site.sets() == [] and site.store.holds() == []


# --- same request again, cancel -----------------------------------------------------------------


def test_repeated_hold_and_release_change_nothing(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.hold()
    assert site.hold()["duplicate"] is True
    assert "another content" in site.hold(setpoint=20.0)["error"]
    for _ in range(3):
        assert site.ask("room/release-hold", hold_id="h1")["known"] is True
        site.run(2)
    assert site.view()["state"] == "closed" and site.view()["reason"] == "released"
    assert site.states() == [("schedule", 19.0)] * 2

    # Replayed after its end, even by a restarted coordinator: never applied again.
    site.boot()
    site.published.clear()
    assert site.hold()["hold"]["state"] == "closed"
    site.run(1)
    assert site.sets() == []
    assert site.ask("room/release-hold", hold_id="other") == {
        "status": "ok",
        "hold_id": "other",
        "known": False,
    }
    site.wall += timedelta(days=8)
    site.step()
    assert site.store.holds() == []


def test_retained_hold_requests_are_dropped() -> None:
    seen: list[str] = []
    transport = _ReconnectCountingTransport(host="x", base_topic="danfoss-rooms")
    transport.subscribe("danfoss-rooms/#", lambda topic, _raw: seen.append(topic))
    for action, retain in (("hold", True), ("release-hold", True), ("hold", False), ("arm", True)):
        topic = f"danfoss-rooms/bridge/request/room/{action}"
        message = types.SimpleNamespace(topic=topic, payload=b"{}", retain=retain)
        transport._on_message(None, None, message)
    assert [t.rsplit("/", 1)[1] for t in seen] == ["hold", "arm"]


# --- the promise: every head is given back -------------------------------------------------------


def test_head_offline_at_the_end_is_returned_when_it_comes_back(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.hold()
    site.run(100)
    late = site.heads["r1h1"]
    site.online(late, False)
    site.run(60)
    view = site.view()
    assert view["state"] == "returning" and view["overdue"] is True
    assert [h["state"] for h in view["heads"]] == ["returned", "owed"]
    assert late.mode == "setpoint"
    site.online(late, True)
    site.run(1)
    assert late.mode == "schedule" and site.view()["state"] == "closed"


def test_lost_returns_are_sent_again_and_an_echo_is_not_a_proof(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.hold()
    site.run(119)
    head = site.heads["r1h0"]
    head.lose_writes = head.lying_echo = True
    site.run(300)
    assert site.view()["state"] == "returning"
    assert head.mode == "setpoint"
    head.lose_writes = False
    site.run(16)
    assert head.mode == "schedule" and site.view()["state"] == "closed"


def test_return_owed_across_a_restart_with_holds_turned_off(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.hold()
    site.run(5)
    site.options["enable_holds"] = False
    site.boot()
    site.run(2)
    assert site.states() == [("schedule", 19.0)] * 2
    assert site.view()["reason"] == "holds_disabled"


def test_end_missed_while_stopped(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.hold()
    site.run(5)
    site.wall += timedelta(hours=3)
    site.boot()
    site.run(2)
    assert site.states() == [("schedule", 16.0)] * 2  # 17:05: the schedule is at setback now


def test_offline_head_proves_nothing(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.hold()
    site.run(119)
    head = site.heads["r1h0"]
    head.lose_writes = head.lying_echo = True
    site.run(2)  # Zigbee2MQTT believes the return was taken
    site.online(head, False)
    for _ in range(20):
        site.report(head)
        site.run(5)
    assert site.view()["state"] == "returning"


def test_disarmed_room_is_not_written_and_says_so(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.hold()
    site.run(5)
    site.armed = ()
    site.boot()
    site.published.clear()
    site.run(180)
    assert site.sets() == []
    assert site.view()["blocked"] == "room not armed" and site.view()["overdue"] is True
    site.armed = ("r1",)
    site.boot()
    site.run(2)
    assert [h.mode for h in site.heads.values()] == ["schedule"] * 2


def test_broker_outage_at_the_end(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.hold()
    site.run(119)
    site.connected = False
    site.published.clear()
    site.run(20)
    assert site.sets() == []
    site.connected = True
    site.run(3)
    assert site.view()["state"] == "closed"


def test_failing_holidays_or_disk_do_not_stop_a_return(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    site = Site(tmp_path, enable_holidays=True)
    site.hold()
    site.run(100)

    def _broken(*_a: Any) -> None:
        raise OSError("broken")

    monkeypatch.setattr(site.coord, "_reconcile_holidays", _broken)
    monkeypatch.setattr(site.store, "save", _broken)
    for _ in range(120):
        with pytest.raises(OSError):
            site.step()
        site.radio()
    assert site.states() == [("schedule", 19.0)] * 2


def test_system_clock_going_back_does_not_stretch_a_hold(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.hold()
    site.step()
    site.wall -= timedelta(days=30)
    site.run(121)
    assert site.view()["reason"] == "clock"
    assert [h.mode for h in site.heads.values()] == ["schedule"] * 2


def test_abandon_is_the_only_way_out_without_proof(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.hold()
    site.online(site.heads["r1h0"], False)
    site.ask("room/release-hold", hold_id="h1")
    site.run(60)
    for action in ("room/delete", "room/set-members"):
        assert "open hold" in site.ask(action, room_id="r1", members=["0xr1h1"])["error"]
    site.ask("room/release-hold", hold_id="h1", abandon=True)
    assert (site.view()["state"], site.view()["reason"]) == ("closed", "abandoned")
    assert site.ask("room/set-members", room_id="r1", members=["0xr1h1"])["status"] == "ok"


# --- other people and other functions ------------------------------------------------------------


def test_dial_turned_during_a_hold_is_kept_then_returned(tmp_path: Path) -> None:
    site = Site(tmp_path, reconcile_drift=True)
    site.hold()
    site.run(10)
    head = site.heads["r1h0"]
    head.setpoint = 17.5
    head.cache = head.real()
    site.report(head)
    site.published.clear()
    site.run(100)
    assert site.sets() == [] and head.setpoint == 17.5
    site.run(20)
    assert site.states() == [("schedule", 19.0)] * 2


def test_unconfirmed_pose_stops_after_three_sends_but_is_still_returned(tmp_path: Path) -> None:
    site = Site(tmp_path)
    head = site.heads["r1h0"]
    head.lose_writes = True
    site.hold()
    site.run(30)
    assert head.poses == 3
    assert [h["state"] for h in site.view()["heads"]] == ["failed", "held"]
    head.lose_writes = False
    head.mode, head.setpoint = "setpoint", 21.0  # the last one arrived in the end
    site.run(95)
    assert site.states() == [("schedule", 19.0)] * 2


def test_mode_request_ends_the_hold(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.hold()
    site.online(site.heads["r1h1"], False)
    site.ask("room/set-mode", room_id="r1", mode="pause", setpoint=12.0)
    site.run(5)
    assert site.view()["reason"] == "superseded" and site.view()["state"] == "returning"
    site.online(site.heads["r1h1"], True)
    site.run(3)
    assert site.states() == [("setpoint", 12.0)] * 2
    assert site.view()["state"] == "closed"


def test_requests_during_a_hold(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.hold()
    for action, extra in (
        ("room/set-schedule", {"days": DAYS}),
        ("room/set-comfort-setback", {"comfort": 20.0}),
        ("room/set-settings", {"preheat": True}),
    ):
        assert "open hold" in site.ask(action, room_id="r1", **extra)["error"]
    assert site.ask("room/set-settings", room_id="r1", max_setpoint=25.0)["status"] == "ok"
    site.ask("room/set-setpoint", room_id="r1", setpoint=18.0)
    assert site.states() == [("setpoint", 18.0)] * 2
    assert "setpoint" not in site.store.get("r1").desired
    site.run(125)
    assert site.states() == [("schedule", 19.0)] * 2


def test_holiday_starting_during_a_hold_applies_at_its_end(tmp_path: Path) -> None:
    site = Site(tmp_path, enable_holidays=True)
    site.hold()
    site.ask(
        "holiday/set",
        holiday_id="away",
        start=(START + timedelta(hours=1)).isoformat(),
        end=(START + timedelta(hours=8)).isoformat(),
        temperature=12.0,
        room_ids=["r1"],
    )
    site.run(110)
    assert site.states() == [("setpoint", 21.0)] * 2
    site.online(site.heads["r1h1"], False)
    site.run(20)
    assert site.states() == [("setpoint", 12.0), ("setpoint", 21.0)]
    # The holiday ends while one head is still owed: both must be on the schedule in the end.
    site.run(360)
    site.online(site.heads["r1h1"], True)
    site.run(5)
    assert site.states() == [("schedule", 16.0)] * 2
    assert site.view()["state"] == "closed"


def test_setpoint_request_over_a_holiday_does_not_outlive_the_hold(tmp_path: Path) -> None:
    site = Site(tmp_path, enable_holidays=True)
    site.hold()
    site.ask(
        "holiday/set",
        holiday_id="away",
        start=(START + timedelta(hours=1)).isoformat(),
        end=(START + timedelta(hours=8)).isoformat(),
        temperature=12.0,
        room_ids=["r1"],
    )
    site.run(90)
    site.ask("room/set-setpoint", room_id="r1", setpoint=18.0)
    assert site.states() == [("setpoint", 18.0)] * 2
    site.run(35)
    assert site.states() == [("setpoint", 12.0)] * 2


def test_many_rooms_are_spread_without_losing_a_return(tmp_path: Path) -> None:
    site = Site(tmp_path, rooms=6, max_writes_per_tick=1)
    for room in site.rooms:
        assert site.hold(room, room_id=room)["status"] == "ok"
    site.run(118)
    most = 0
    for _ in range(40):
        site.published.clear()
        site.step()
        most = max(most, len({t for t, _b in site.sets()}))
    assert most == 4
    assert site.states() == [("schedule", 19.0)] * 12


def test_options() -> None:
    config = load_coordinator_config(build_arg_parser().parse_args([]))
    assert config.enable_holds is False and config.hold_max_duration_s == 43200.0
    args = build_arg_parser().parse_args(["--enable-holds", "--hold-max-duration-s", "3600"])
    config = load_coordinator_config(args)
    assert config.enable_holds is True and config.hold_max_duration_s == 3600.0


# --- found by review -----------------------------------------------------------------------------


def test_setpoint_request_during_the_return_is_refused(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.hold()
    site.run(5)
    early, late = site.heads.values()
    site.online(late, False)
    site.ask("room/release-hold", hold_id="h1")
    site.run(3)
    assert "open hold" in site.ask("room/set-setpoint", room_id="r1", setpoint=18.0)["error"]
    assert (early.mode, early.setpoint) == ("schedule", 19.0)
    site.online(late, True)
    site.run(5)
    assert site.view()["state"] == "closed"
    assert site.states() == [("schedule", 19.0)] * 2
    assert "setpoint" not in site.store.get("r1").desired


def test_refusal_is_answered_even_if_the_hold_closes_meanwhile(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    site = Site(tmp_path)
    site.hold()
    site.run(1)
    site.online(site.heads["r1h1"], False)
    site.ask("room/release-hold", hold_id="h1")
    respond = site.coord._respond

    def _late(action: str, *args: Any) -> None:
        if action == "room/set-setpoint":
            site.online(site.heads["r1h1"], True)
            site.run(3)
        respond(action, *args)

    monkeypatch.setattr(site.coord, "_respond", _late)
    monkeypatch.setattr(site.coord, "_check_not_held", lambda _rooms: None)
    assert "open hold" in site.ask("room/set-setpoint", room_id="r1", setpoint=18.0)["error"]
    assert site.view()["state"] == "closed"
    assert site.states() == [("schedule", 19.0)] * 2


@pytest.mark.parametrize("pause", [True, False])
def test_slow_setpoint_job_writes_nothing_after_the_hold(tmp_path: Path, pause: bool) -> None:
    """The job waits on a silent head; the hold ends before it reaches the next ones."""
    site = Site(tmp_path, heads=3, setpoint_timeout_s=0.4)
    site.hold()
    site.run(5)
    first = site.heads["r1h0"]
    first.lose_writes = True
    body = {"room_id": "r1", "setpoint": 25.0}
    site.inject("danfoss-rooms/bridge/request/room/set-setpoint", body)
    job = site.coord._jobs[-1]
    time.sleep(0.05)
    site.radio()
    if pause:
        body = {"room_id": "r1", "mode": "pause", "setpoint": 12.0}
        site.inject("danfoss-rooms/bridge/request/room/set-mode", body)
    else:
        site.inject("danfoss-rooms/bridge/request/room/release-hold", {"hold_id": "h1"})
    first.lose_writes = False
    site.run(5)
    assert site.view()["state"] == "closed"
    assert job.is_alive()
    for thread in list(site.coord._jobs):
        thread.join(timeout=5)
    site.run(5)
    assert site.states() == [("setpoint", 12.0) if pause else ("schedule", 19.0)] * 3


def test_answer_to_a_mode_request_needs_a_fresh_report(tmp_path: Path) -> None:
    site = Site(tmp_path, heads=1)
    site.hold()
    head = site.heads["r1h0"]
    head.cache = {"programming_operation_mode": "schedule", "occupied_heating_setpoint": 19.0}
    site.report(head)  # an old state, repeated before the request
    head.lose_writes = True
    reply = site.ask("room/set-mode", room_id="r1", mode="schedule")
    assert reply["heads"][0]["status"] != "applied"


def test_mode_changed_twice_during_the_return(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.hold()
    site.run(5)
    early, late = site.heads.values()
    site.online(late, False)
    site.ask("room/release-hold", hold_id="h1")
    site.run(3)
    assert site.view()["heads"][0]["state"] == "returned"
    site.ask("room/set-mode", room_id="r1", mode="pause", setpoint=12.0)
    assert early.setpoint == 12.0
    early.lose_writes = True
    site.ask("room/set-mode", room_id="r1", mode="schedule")
    early.lose_writes = False
    site.online(late, True)
    site.run(5)
    assert site.view()["state"] == "closed"
    assert site.states() == [("schedule", 19.0)] * 2


def test_states_replayed_after_an_outage_are_not_an_answer(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.connect_generation = 1
    site.boot()
    site.hold()
    site.run(118)
    head = site.heads["r1h0"]
    head.lose_writes = head.lying_echo = True
    while not any(t == "zigbee2mqtt/r1h0/get" for t, _b in site.published):
        site.pending.clear() if site.pending and site.pending[-1][0].endswith("/get") else None
        site.now += 15
        site.wall += timedelta(seconds=15)
        site.coord.tick()
        if not any(t == "zigbee2mqtt/r1h0/get" for t, _b in site.published):
            site.radio()
    site.pending.clear()  # the read is lost in an outage shorter than a tick
    site.connect_generation = 2
    site.report(head)
    head.lose_writes = False
    site.now += 15
    site.wall += timedelta(seconds=15)
    site.coord.tick()
    assert site.view()["heads"][0]["state"] == "owed"
    site.radio()
    site.run(3)
    assert head.mode == "schedule" and site.view()["state"] == "closed"


def test_offline_known_before_the_device_list(tmp_path: Path) -> None:
    site = Site(tmp_path)
    devices = site.device_list()
    site.inject("zigbee2mqtt/bridge/devices", devices[1:])
    site.inject("zigbee2mqtt/r1h0/availability", {"state": "offline"})
    site.inject("zigbee2mqtt/bridge/devices", devices)
    site.report(site.heads["r1h0"])
    assert "offline" in site.hold()["error"]


def test_offline_before_the_device_list_delays_the_end_of_a_holiday(tmp_path: Path) -> None:
    site = Site(tmp_path, enable_holds=False, enable_holidays=True)
    site.ask(
        "holiday/set",
        holiday_id="away",
        start=(START - timedelta(hours=1)).isoformat(),
        end=(START + timedelta(hours=1)).isoformat(),
        temperature=12.0,
        room_ids=["r1"],
    )
    site.run(1)
    assert site.states() == [("setpoint", 12.0)] * 2
    site.wall += timedelta(hours=2)
    site.availability_first = True
    for head in site.heads.values():
        head.reachable = False
    site.published.clear()
    site.boot()
    site.step()
    assert site.sets() == []
    for head in site.heads.values():
        site.online(head, True)
    site.run(2)
    assert site.states() == [("schedule", 19.0)] * 2
    assert len(site.sets()) == 16  # seven days and the mode, once per head


def test_offline_before_the_device_list_holds_back_the_proof(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.availability_first = True
    site.hold()
    site.run(5)
    head = site.heads["r1h0"]
    head.lose_writes = head.lying_echo = True
    site.ask("room/release-hold", hold_id="h1")
    head.reachable = False
    site.boot()
    for _ in range(40):
        site.run(1)
        site.report(head)
    assert [h["online"] for h in site.view()["heads"]] == [False, True]
    assert site.view()["state"] == "returning"
    head.lose_writes = False
    site.online(head, True)
    site.run(1.5)
    assert site.view()["state"] == "closed" and head.mode == "schedule"


def test_same_transaction_gets_the_current_state(tmp_path: Path) -> None:
    site = Site(tmp_path)
    assert site.hold(transaction="t-1")["hold"]["state"] == "active"
    site.ask("room/release-hold", hold_id="h1", transaction="t-2")
    site.run(3)
    again = site.hold(transaction="t-1")
    assert (again["hold"]["state"], again["duplicate"]) == ("closed", True)


def test_one_broken_hold_does_not_block_the_others(tmp_path: Path) -> None:
    site = Site(tmp_path, rooms=2)
    for room in site.rooms:
        site.hold(room, room_id=room)
    site.run(5)
    data = json.loads(site.path.read_text())
    data["rooms"] = [r for r in data["rooms"] if r["room_id"] != "r1"]
    site.path.write_text(json.dumps(data))
    site.boot()
    site.run(125)
    assert site.view("r2")["state"] == "closed"
    assert (site.view("r1")["state"], site.view("r1")["blocked"]) == ("active", "room unknown")
    site.ask("room/release-hold", hold_id="r1", abandon=True)
    assert site.view("r1")["state"] == "closed"


def test_damaged_progress_is_returned_again(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.hold()
    site.run(5)
    data = json.loads(site.path.read_text())
    data["holds"][0].update(state="returning", returning_since="x")
    data["holds"][0]["heads"] = {"r1h0": "held"}
    site.path.write_text(json.dumps(data))
    site.boot()
    site.run(3)
    assert site.states() == [("schedule", 19.0)] * 2


@pytest.mark.parametrize("by_hand", [True, False])
def test_change_right_after_the_pose_is_not_undone(tmp_path: Path, by_hand: bool) -> None:
    site = Site(tmp_path, heads=6)
    site.hold()  # four heads written, two still waiting
    if by_hand:
        head = site.heads["r1h0"]
        head.setpoint = 17.5
        head.cache = head.real()
        site.report(head)
        site.run(10)
        assert head.setpoint == 17.5
    else:
        site.ask("room/set-setpoint", room_id="r1", setpoint=18.0)
        site.run(10)
        assert {h.setpoint for h in site.heads.values()} == {18.0}
    site.run(125)
    assert site.states() == [("schedule", 19.0)] * 6


def test_schedule_mode_with_the_held_setpoint_is_not_a_return(tmp_path: Path) -> None:
    site = Site(tmp_path)
    head = site.heads["r1h0"]
    site.hold()
    site.run(119)
    head.ignore_setpoint = True
    site.run(120)
    assert (head.mode, head.setpoint) == ("schedule", 21.0)
    assert site.view()["state"] == "returning" and site.view()["overdue"] is True
    head.setpoint = 20.0  # now somebody's choice
    head.cache = head.real()
    site.report(head)
    site.run(20)
    assert site.view()["state"] == "closed" and head.setpoint == 20.0


def test_clock_back_then_restart(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.hold()
    site.run(5)
    site.wall -= timedelta(days=1)
    site.boot()
    site.run(3)
    assert site.view()["reason"] == "clock"
    assert [h.mode for h in site.heads.values()] == ["schedule"] * 2


def test_overdue_in_spite_of_the_clock(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.hold()
    site.online(site.heads["r1h0"], False)
    site.ask("room/release-hold", hold_id="h1")
    site.run(14)
    assert site.view()["overdue"] is False
    site.wall -= timedelta(hours=6)
    site.run(2)
    assert site.view()["overdue"] is True


def test_refused_while_a_job_runs(tmp_path: Path) -> None:
    site = Site(tmp_path)
    release = threading.Event()
    site.coord._spawn_job("settings", "r1", release.wait)
    end = (START + timedelta(hours=1)).isoformat()
    request = {"hold_id": "h1", "room_id": "r1", "setpoint": 21.0, "end": end}
    site.inject("danfoss-rooms/bridge/request/room/hold", request)
    assert "still running" in site.last("response/room/hold")["error"]
    release.set()
    for thread in site.coord._jobs:
        thread.join(timeout=5)
    assert site.hold()["status"] == "ok"


def test_disarm_is_refused_while_held(tmp_path: Path) -> None:
    site = Site(tmp_path, allow_runtime_arming=True)
    site.armed = ()
    site.boot()
    site.ask("room/arm", room_id="r1")
    site.hold()
    assert "open hold" in site.ask("room/disarm", room_id="r1")["error"]


def test_unreported_head_and_huge_number_are_refused(tmp_path: Path) -> None:
    site = Site(tmp_path)
    assert site.hold(setpoint=10**400)["status"] == "error"
    site.inject("zigbee2mqtt/bridge/devices", site.device_list()[1:])
    assert "not every head" in site.hold()["error"]


def test_preheat_is_part_of_the_return(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.store.update_desired("r1", {"preheat": True})
    site.hold()
    site.run(125)
    assert {h.mode for h in site.heads.values()} == {"schedule_with_preheat"}
    assert site.view()["state"] == "closed"


def test_missing_preheat_is_not_a_return(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.store.update_desired("r1", {"preheat": True})
    site.hold()
    site.run(119)
    for head in site.heads.values():
        head.lose_writes = True
        head.mode, head.setpoint = "schedule", 19.0
        head.cache = head.real()
    for _ in range(10):
        site.run(1)
        for head in site.heads.values():
            site.report(head)
    assert site.view()["state"] == "returning"


def test_returns_come_before_poses(tmp_path: Path) -> None:
    site = Site(tmp_path, rooms=2)
    site.hold("a", room_id="r1")
    site.hold("b", room_id="r2", hours=1)
    site.step()
    site.ask("room/release-hold", hold_id="b")
    assert [h.hold_id for h in sorted(site.store.holds(), key=return_first)] == ["b", "a"]


def test_head_back_online_is_tried_at_once(tmp_path: Path) -> None:
    site = Site(tmp_path)
    site.hold()
    site.run(119)
    head = site.heads["r1h0"]
    head.lose_writes = True
    site.run(41)  # the next try is now up to 15 minutes away
    site.online(head, False)
    head.lose_writes = False
    site.run(2)
    site.online(head, True)
    site.run(1.5)
    assert head.mode == "schedule" and site.view()["state"] == "closed"


def test_retries_are_spaced(tmp_path: Path) -> None:
    site = Site(tmp_path, mode_change_keeps_schedule=True)
    site.hold()
    site.run(119)
    for head in site.heads.values():
        head.lose_writes = True
    site.published.clear()
    site.run(61)
    # at 0, 1, 3, 8, 23, 38 and 53 minutes
    assert len([t for t, _b in site.sets() if "r1h0" in t]) == 7


def test_run_coordinator_passes_the_options(tmp_path: Path, monkeypatch: Any) -> None:
    seen: dict[str, Any] = {}

    class _Spy(RoomCoordinator):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            seen.update(kwargs)
            super().__init__(*args, **kwargs)

    monkeypatch.setattr(room_coordinator, "RoomCoordinator", _Spy)
    site = Site(tmp_path)
    stop = threading.Event()
    stop.set()
    args = ["--enable-holds", "--hold-max-duration-s", "3600", "--store-path", str(site.path)]
    config = load_coordinator_config(build_arg_parser().parse_args(args))
    room_coordinator.run_coordinator(config, transport=site, stop_event=stop)
    assert (seen["enable_holds"], seen["hold_max_duration_s"]) == (True, 3600.0)


def test_unusable_options_are_refused(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="tick"):
        load_coordinator_config(
            build_arg_parser().parse_args(["--enable-holds", "--tick-interval-s", "0"])
        )
    for bad in (0.0, float("nan"), float("inf")):
        with pytest.raises(ValueError, match="hold_max_duration_s"):
            Site(tmp_path / str(bad), hold_max_duration_s=bad)


def test_real_threads(tmp_path: Path) -> None:
    """Requests, reports and ticks from different threads: no deadlock, every head returned."""
    site = Site(tmp_path, heads=3)
    site.hold()
    stop = threading.Event()

    def _loop(work: Any) -> None:
        while not stop.is_set():
            work()
            time.sleep(0.001)

    lock = threading.Lock()

    def _radio() -> None:
        with lock:
            site.radio()

    modes = iter(["pause", "schedule"] * 1000)

    def _asks() -> None:
        body = {"room_id": "r1", "mode": next(modes), "setpoint": 12.0}
        site.inject("danfoss-rooms/bridge/request/room/set-mode", body)
        time.sleep(0.02)

    threads = [
        threading.Thread(target=_loop, args=(w,), daemon=True)
        for w in (site.coord.tick, _radio, _asks, site.coord.republish)
    ]
    for thread in threads:
        thread.start()
    time.sleep(1.0)
    stop.set()
    for thread in threads:
        thread.join(timeout=5)
        assert not thread.is_alive()
    site.ask("room/set-mode", room_id="r1", mode="schedule")
    site.run(10)
    assert {h.mode for h in site.heads.values()} == {"schedule"}
    assert site.view()["state"] == "closed"


# --- random lives --------------------------------------------------------------------------------


@pytest.mark.parametrize("seed", range(60))
def test_whatever_happens_every_head_ends_where_it_must(tmp_path: Path, seed: int) -> None:
    """Losses, false echoes, restarts, outages, dials, holidays: then everything works again."""
    rng = random.Random(seed)
    site = Site(
        tmp_path,
        rooms=2,
        enable_holidays=True,
        reconcile_drift=rng.random() < 0.5,
        mode_change_keeps_schedule=rng.random() < 0.5,
    )
    if rng.random() < 0.5:
        begin = START + timedelta(minutes=rng.randint(5, 200))
        site.ask(
            "holiday/set",
            holiday_id="away",
            start=begin.isoformat(),
            end=(begin + timedelta(minutes=rng.randint(10, 400))).isoformat(),
            temperature=12.0,
            room_ids=site.rooms,
        )
    for room in site.rooms:
        assert site.hold(room, hours=rng.uniform(0.2, 3), room_id=room)["status"] == "ok"
    still_open = set(site.rooms)

    def _step(seconds: float) -> None:
        """One pass; a hold that says it is closed must be true on the real heads, right then."""
        site.now += seconds
        site.wall += timedelta(seconds=seconds)
        site.coord.tick()
        for hold in site.store.holds():
            if hold.state == "closed" and hold.hold_id in still_open:
                still_open.discard(hold.hold_id)
                mode = "schedule" if hold.target == "schedule" else "setpoint"
                heads = [site.heads[a[2:]] for a in hold.members]
                assert {h.mode for h in heads} == {mode}
                _, _, value = hold.target.partition("@")
                wanted = (float(value),) if value else (19.0, 16.0)
                assert all(h.turned or h.setpoint in wanted for h in heads)
        site.radio()

    for _ in range(300):
        head = rng.choice(list(site.heads.values()))
        event = rng.random()
        if event < 0.05:
            site.online(head, not head.reachable)
        elif event < 0.10:
            head.lose_writes = not head.lose_writes
            head.lying_echo = rng.random() < 0.5
        elif event < 0.13 and head.reachable:
            head.setpoint, head.turned = rng.choice([15.0, 18.0, 23.0]), True
            head.cache = head.real()
        elif event < 0.15:
            site.connected = not site.connected
        elif event < 0.17:
            site.boot()
        elif event < 0.19:
            site.ask("room/set-setpoint", room_id=rng.choice(site.rooms), setpoint=20.0)
            for other in site.heads.values():
                other.turned = other.turned or other.setpoint == 20.0
        elif event < 0.20:
            site.ask("room/set-mode", room_id=rng.choice(site.rooms), mode="schedule")
        elif event < 0.21:
            site.ask("room/release-hold", hold_id=rng.choice(site.rooms))
        elif event < 0.6 and (head.reachable or rng.random() < 0.1):
            site.report(head)
        _step(rng.choice([15.0, 15.0, 60.0]))

    site.connected = True
    for head in site.heads.values():
        head.lose_writes = False
        site.online(head, True)
        head.cache = head.real()
        site.report(head)
    site.wall = max(site.wall, START + timedelta(hours=3))
    for _ in range(160):
        _step(15.0)
    assert still_open == set()
