"""Holiday edges followed until every head is read back (``docs/holiday-transitions.md``).

Simulated heads only, no network, no site data.
"""

from __future__ import annotations

import json
import threading
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

import pytest
from test_room_hold import DAYS, START, Site

HOLIDAY = ("setpoint", 12.0)
BACK = ("schedule", 19.0)


def _site(tmp_path: Path, **options: Any) -> Site:
    return Site(tmp_path, **{"enable_holidays": True, "enable_holds": False, **options})


def _away(site: Site, hid: str = "away", start: float = 1, end: float = 2, **over: Any) -> Any:
    """A holiday from ``start`` to ``end`` hours after ``START``."""
    return site.ask(
        "holiday/set",
        **{
            "holiday_id": hid,
            "start": (START + timedelta(hours=start)).isoformat(),
            "end": (START + timedelta(hours=end)).isoformat(),
            "temperature": 12.0,
            "room_ids": site.rooms,
            **over,
        },
    )


# --- the defect: a head that misses an edge -----------------------------------------------------


@pytest.mark.parametrize("fault", ["offline", "lost"])
def test_head_missing_the_end_goes_back_later(tmp_path: Path, fault: str) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    assert site.states() == [HOLIDAY] * 2
    head = site.heads["r1h1"]
    if fault == "offline":
        site.online(head, False)
    else:
        head.lose_writes = True
    site.run(60)
    assert site.states() == [BACK, HOLIDAY]
    if fault == "offline":
        site.online(head, True)
    head.lose_writes = False
    site.run(20)
    assert site.states() == [BACK] * 2


@pytest.mark.parametrize("fault", ["offline", "lost"])
def test_head_missing_the_start_joins_later(tmp_path: Path, fault: str) -> None:
    site = _site(tmp_path)
    _away(site, end=8)
    head = site.heads["r1h1"]
    if fault == "offline":
        site.online(head, False)
    else:
        head.lose_writes = True
    site.run(70)
    assert site.states() == [HOLIDAY, BACK]
    if fault == "offline":
        site.online(head, True)
    head.lose_writes = False
    site.run(20)
    assert site.states() == [HOLIDAY] * 2


# --- the nominal life ---------------------------------------------------------------------------


def _transition(site: Site, room: int = 0) -> Any:
    return site.last("rooms")[room].get("transition")


def test_edges_are_sent_once_when_all_goes_well(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(65)
    assert site.states() == [HOLIDAY] * 2
    assert [h.poses for h in site.heads.values()] == [1, 1]
    assert _transition(site) is None and site.store.transitions() == []
    site.published.clear()
    site.run(65)
    assert site.states() == [BACK] * 2
    assert len([t for t, _b in site.sets() if "r1h0" in t]) == 8  # seven days, then the mode
    assert _transition(site) is None
    assert "transitions" not in site.path.read_text()
    site.published.clear()
    site.heads["r1h0"].setpoint = site.heads["r1h0"].cache["occupied_heating_setpoint"] = 22.0
    site.report(site.heads["r1h0"])  # a dial turned later is kept
    site.run(60)
    assert site.sets() == []


def test_many_heads_are_spread(tmp_path: Path) -> None:
    site = _site(tmp_path, rooms=5)
    _away(site)
    site.run(119)
    most = 0
    for _ in range(20):
        site.published.clear()
        site.step()
        most = max(most, len({t for t, _b in site.sets()}))
    assert most <= 4
    assert site.states() == [BACK] * 10


# --- proof and persistence ----------------------------------------------------------------------


def test_owed_head_is_shown_then_overdue(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    site.online(site.heads["r1h1"], False)
    site.run(52)
    seen = _transition(site)
    assert (seen["to"], seen["overdue"], seen["blocked"]) == ("schedule", False, None)
    assert seen["heads_owed"] == ["0xr1h1"]
    site.run(20)
    assert _transition(site)["overdue"] is True
    site.online(site.heads["r1h1"], True)
    site.run(2)
    assert _transition(site) is None


def test_echo_of_a_lost_write_is_not_a_proof(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    head = site.heads["r1h0"]
    head.lose_writes = head.lying_echo = True
    site.run(60)
    assert (head.mode, head.setpoint) == HOLIDAY
    assert _transition(site)["heads_owed"] == ["0xr1h0"]
    head.lose_writes = False
    site.run(20)
    assert site.states() == [BACK] * 2


@pytest.mark.parametrize("edge", ["start", "end"])
def test_restart_while_owed(tmp_path: Path, edge: str) -> None:
    site = _site(tmp_path)
    _away(site, end=2 if edge == "end" else 20)
    if edge == "end":
        site.run(70)
    head = site.heads["r1h1"]
    site.online(head, False)
    site.run(70)
    site.boot()
    site.run(5)
    assert _transition(site)["heads_owed"] == ["0xr1h1"]
    site.boot()
    site.online(head, True)
    site.run(5)
    assert site.states() == [BACK if edge == "end" else HOLIDAY] * 2


def test_stopped_across_the_end_and_before_the_first_write(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    site.wall += timedelta(hours=1)
    site.connected = False  # the edge is decided and stored, nothing can leave
    site.published.clear()
    site.boot()
    assert site.sets() == []
    assert site.store.get_holiday("away").active is False
    site.connected = True
    site.boot()
    site.run(5)
    assert site.states() == [BACK] * 2


def test_broker_outage_at_the_end(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    site.connected = False
    site.run(60)
    assert site.states() == [HOLIDAY] * 2
    site.connected = True
    site.run(5)
    assert site.states() == [BACK] * 2


def test_failing_disk_does_not_stop_the_return(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)

    def _full() -> None:
        raise OSError("no space left")

    monkeypatch.setattr(site.store, "save", _full)
    site.run(60)
    assert site.states() == [BACK] * 2


@pytest.mark.parametrize("missing", [["r2h0"], ["r2h0", "r2h1"]])
def test_head_not_listed_at_the_end(tmp_path: Path, missing: list[str]) -> None:
    """It is owed its return, and does not make the other rooms repeat theirs."""
    site = _site(tmp_path, rooms=2)
    _away(site)
    site.run(70)
    known = site.device_list()
    site.inject(
        "zigbee2mqtt/bridge/devices", [d for d in known if d["friendly_name"] not in missing]
    )
    site.run(60)
    site.published.clear()
    site.ask("room/set-mode", room_id="r1", mode="manual", setpoint=18.0)
    site.run(30)
    assert site.states()[:2] == [("setpoint", 18.0)] * 2  # not taken back at every pass
    site.inject("zigbee2mqtt/bridge/devices", known)
    site.run(5)
    assert site.states()[2:] == [BACK] * 2
    assert site.store.transitions() == []


# --- cancel, edit, overlap ----------------------------------------------------------------------


@pytest.mark.parametrize("how", ["cancel", "edit", "move"])
def test_leaving_early_with_a_head_offline(tmp_path: Path, how: str) -> None:
    site = _site(tmp_path, rooms=2)
    _away(site, end=20)
    site.run(70)
    late = site.heads["r1h1"]
    site.online(late, False)
    if how == "cancel":
        site.ask("holiday/cancel", holiday_id="away")
    elif how == "edit":
        _away(site, end=20, room_ids=["r2"])
    else:
        _away(site, start=10, end=20)
    site.run(30)
    site.online(late, True)
    site.run(5)
    assert site.states()[:2] == [BACK] * 2


def test_overlapping_holidays_with_a_head_offline(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site, "short", end=2, temperature=8.0)
    _away(site, "long", start=1.5, end=4)
    site.run(80)
    late = site.heads["r1h1"]
    assert site.states() == [("setpoint", 8.0)] * 2
    site.online(late, False)
    site.run(60)  # the long one started, the short one ended
    assert site.states() == [HOLIDAY, ("setpoint", 8.0)]
    site.online(late, True)
    site.run(5)
    assert site.states() == [HOLIDAY] * 2
    site.online(late, False)
    site.run(120)
    site.online(late, True)
    site.run(5)
    assert site.states() == [("schedule", 16.0)] * 2  # after 17:00
    assert site.store.transitions() == []


# --- what the user asks -------------------------------------------------------------------------


@pytest.mark.parametrize("mode", ["manual", "pause"])
def test_mode_asked_during_the_holiday_ends_with_it(tmp_path: Path, mode: str) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    site.ask("room/set-mode", room_id="r1", mode=mode, setpoint=15.0)
    site.run(5)
    site.published.clear()
    site.run(40)
    assert site.states() == [("setpoint", 15.0)] * 2
    assert site.sets() == []  # kept while the holiday runs
    late = site.heads["r1h1"]
    site.online(late, False)
    site.run(30)
    site.online(late, True)
    site.run(10)
    assert site.states() == [BACK] * 2
    assert site.store.get("r1").desired["mode"] == "schedule"
    # Asked again after the end, it stays.
    site.ask("room/set-mode", room_id="r1", mode=mode, setpoint=15.0)
    site.run(60)
    assert site.states() == [("setpoint", 15.0)] * 2


def test_mode_asked_ends_with_a_cancelled_holiday_but_not_with_one_of_two(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site, "a", end=20)
    _away(site, "b", end=20)
    site.run(70)
    site.ask("room/set-mode", room_id="r1", mode="manual", setpoint=15.0)
    site.ask("holiday/cancel", holiday_id="a")
    site.run(5)
    assert site.states() == [("setpoint", 15.0)] * 2
    site.ask("holiday/cancel", holiday_id="b")
    site.run(5)
    assert site.states() == [BACK] * 2


@pytest.mark.parametrize("mode", ["manual", "pause"])
def test_mode_asked_while_a_return_is_owed(tmp_path: Path, mode: str) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    late = site.heads["r1h1"]
    site.online(late, False)
    site.run(60)
    site.ask("room/set-mode", room_id="r1", mode=mode, setpoint=15.0)
    site.online(late, True)
    site.run(20)
    assert site.states() == [("setpoint", 15.0)] * 2
    assert site.store.get("r1").desired["mode"] == mode
    site.published.clear()
    site.run(60)
    assert site.sets() == []


def test_setpoint_during_the_holiday_ends_with_it(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    site.ask("room/set-setpoint", room_id="r1", setpoint=18.0)
    site.run(20)
    assert site.states() == [("setpoint", 18.0)] * 2
    site.run(40)
    assert site.states() == [BACK] * 2


@pytest.mark.parametrize("asked", [21.0, 12.0])  # 12: the holiday temperature itself
def test_setpoint_while_a_return_is_owed_is_kept(tmp_path: Path, asked: float) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    late = site.heads["r1h1"]
    site.online(late, False)
    site.run(55)
    site.ask("room/set-setpoint", room_id="r1", setpoint=asked)
    site.online(late, True)
    site.run(20)
    assert site.states() == [("schedule", asked)] * 2
    assert site.store.transitions() == []


def test_new_week_while_a_return_is_owed(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    late = site.heads["r1h1"]
    site.online(late, False)
    site.run(55)
    days = {d: [{"start": "08:00", "end": "18:00"}] for d in ("mon", "tue", "wed", "thu", "fri")}
    site.ask("room/set-schedule", room_id="r1", days=days, comfort=20.0, setback=15.0)
    site.published.clear()
    site.online(late, True)
    site.run(5)
    weeks = [b["weekly_schedule"] for t, b in site.sets() if "r1h1" in t and "weekly_schedule" in b]
    assert len(weeks) == 7
    assert {t["heat_setpoint"] for w in weeks for t in w["transitions"]} == {15.0, 20.0}
    assert (late.mode, late.setpoint) == ("schedule", 20.0)


def test_head_that_cannot_hold_the_temperature_is_done_at_its_limit(tmp_path: Path) -> None:
    site = _site(tmp_path, heads=1)
    head = site.heads["r1h0"]
    site.inject(f"zigbee2mqtt/{head.name}", {"min_heat_setpoint_limit": 14.0})
    _away(site, end=20)
    site.run(59)
    head.setpoint = 14.0
    head.ignore_setpoint = True
    site.run(5)
    assert site.states() == [("setpoint", 14.0)]
    assert site.store.transitions() == []


# --- holds, arming, members ---------------------------------------------------------------------


def test_edges_during_an_open_hold(tmp_path: Path) -> None:
    site = _site(tmp_path, enable_holds=True)
    _away(site, start=0.5, end=1)
    assert site.hold()["status"] == "ok"
    site.run(110)
    assert site.states() == [("setpoint", 21.0)] * 2  # both edges are past
    assert site.store.transitions() == []
    site.run(15)
    assert site.states() == [BACK] * 2


def test_hold_takes_over_what_is_still_owed(tmp_path: Path) -> None:
    site = _site(tmp_path, enable_holds=True)
    _away(site)
    site.run(70)
    head = site.heads["r1h0"]
    head.lose_writes = head.lying_echo = True
    site.run(50.5)
    assert site.store.transitions() != []
    head.cache = {"programming_operation_mode": "schedule", "occupied_heating_setpoint": 19.0}
    site.report(head)
    assert site.hold(hours=3)["status"] == "ok"
    assert site.store.transitions() == []
    head.lose_writes = False
    site.run(70)
    assert site.states() == [("schedule", 16.0)] * 2  # after 17:00


def test_room_not_armed_at_the_end(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    site.armed = ()
    site.boot()
    site.published.clear()
    site.run(60)
    assert site.sets() == []
    assert _transition(site)["blocked"] == "room not armed"
    site.armed = ("r1",)
    site.boot()
    site.run(5)
    assert site.states() == [BACK] * 2


@pytest.mark.parametrize("edge", ["start", "end"])
def test_holidays_turned_off(tmp_path: Path, edge: str) -> None:
    site = _site(tmp_path)
    _away(site, end=2 if edge == "end" else 20)
    if edge == "end":
        site.run(70)
    late = site.heads["r1h1"]
    site.online(late, False)
    site.run(60)
    site.options["enable_holidays"] = False
    site.boot()
    site.online(late, True)
    site.run(20)
    if edge == "end":
        assert site.states() == [BACK] * 2
    else:
        assert site.states() == [HOLIDAY, BACK]
        assert _transition(site)["blocked"] == "holidays off"


def test_head_moved_to_another_room_owes_nothing(tmp_path: Path) -> None:
    site = _site(tmp_path, rooms=2)
    _away(site, room_ids=["r1"])
    site.run(70)
    late = site.heads["r1h1"]
    site.online(late, False)
    site.run(60)
    site.ask("room/set-members", room_id="r1", members=["0xr1h0"])
    site.ask("room/set-members", room_id="r2", members=["0xr2h0", "0xr2h1", "0xr1h1"])
    site.published.clear()
    site.online(late, True)
    site.run(20)
    assert site.sets() == [] and site.store.transitions() == []


def test_deleted_room_owes_nothing(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    site.online(site.heads["r1h1"], False)
    site.run(130)
    site.ask("room/delete", room_id="r1")
    assert site.store.transitions() == []
    site.boot()
    site.run(1)


def test_drift_is_still_corrected_on_the_other_heads(tmp_path: Path) -> None:
    site = _site(tmp_path, reconcile_drift=True)
    _away(site)
    site.run(70)
    late = site.heads["r1h1"]
    late.lose_writes = True
    site.run(60)
    ok = site.heads["r1h0"]
    ok.mode = ok.cache["programming_operation_mode"] = "setpoint"
    site.report(ok)
    site.run(1)
    assert ok.mode == "schedule"
    late.lose_writes = False
    site.run(20)
    assert late.mode == "schedule"


# --- found by review ------------------------------------------------------------------------------


def _disk_images(
    site: Site, act: Any, monkeypatch: pytest.MonkeyPatch
) -> list[tuple[str, list[tuple[str, float]]]]:
    """Run ``act``; return the disk and the heads after each save, as a power cut leaves them."""
    images: list[tuple[str, list[tuple[str, float]]]] = []
    save = site.store.save

    def _save() -> None:
        save()
        images.append((site.path.read_text(), site.states()))

    with monkeypatch.context() as patch:
        patch.setattr(site.store, "save", _save)
        act()
    return images


@pytest.mark.parametrize("change", ["start", "end", "remove", "postpone", "cancel", "warmer"])
def test_power_cut_between_two_saves(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, change: str
) -> None:
    site = _site(tmp_path, rooms=2)
    _away(site, end=4)
    if change != "start":
        site.run(70)
    acts: dict[str, Any] = {
        "start": lambda: site.run(62),
        "end": lambda: site.run(180),
        "remove": lambda: _away(site, end=4, room_ids=["r2"]),
        "postpone": lambda: _away(site, start=10, end=20),
        "cancel": lambda: site.ask("holiday/cancel", holiday_id="away"),
        "warmer": lambda: _away(site, end=4, temperature=14.0),
    }
    images = _disk_images(site, acts[change], monkeypatch)
    assert images
    for image, states in images:
        site.path.write_text(image)
        site.wall = START + timedelta(hours=6)
        for head, (mode, setpoint) in zip(site.heads.values(), states, strict=True):
            head.mode, head.setpoint = mode, setpoint
            head.cache = head.real()
        site.boot()
        site.run(5)
        assert {h.mode for h in site.heads.values()} == {"schedule"}, image


@pytest.mark.parametrize("request_", ["set-mode", "restore-schedule", "set-schedule", "manual"])
def test_request_during_the_holiday_missed_by_a_head(tmp_path: Path, request_: str) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    late = site.heads["r1h1"]
    site.online(late, False)
    body = {
        "set-mode": {"mode": "schedule"},
        "set-schedule": {"days": DAYS, "comfort": 19.0, "setback": 16.0},
        "manual": {"mode": "manual", "setpoint": 18.0},
    }.get(request_, {})
    site.ask(f"room/{'set-mode' if request_ == 'manual' else request_}", room_id="r1", **body)
    site.run(5)
    site.online(late, True)
    site.run(5)
    wanted = ("setpoint", 18.0) if request_ == "manual" else BACK
    assert site.states() == [wanted] * 2
    site.run(60)
    assert site.states() == [BACK] * 2  # the holiday is over


def test_start_waits_for_a_disk_that_can_store_it(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    site = _site(tmp_path)
    _away(site, end=3)
    site.published.clear()

    def _full() -> None:
        raise OSError("no space left")

    with monkeypatch.context() as patch:
        patch.setattr(site.store, "_write", _full)
        site.run(70)
        assert site.sets() == []  # a return could not be promised
        assert site.store.get("r1").desired["mode"] == "schedule"
        assert "cannot be stored" in _away(site, end=4)["error"]
        assert site.store.get_holiday("away").end == (START + timedelta(hours=3)).isoformat()
    site.run(5)
    assert site.states() == [HOLIDAY] * 2
    site.run(120)
    assert site.states() == [("schedule", 16.0)] * 2  # after 17:00


def test_return_asked_with_holidays_off_goes_on(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site, end=20)
    late = site.heads["r1h1"]
    late.mode, late.setpoint = HOLIDAY
    site.online(late, False)
    site.run(70)
    site.options["enable_holidays"] = False
    site.boot()
    site.run(1)
    assert _transition(site)["blocked"] == "holidays off"
    site.ask("room/set-mode", room_id="r1", mode="schedule")
    site.online(late, True)
    site.run(5)
    assert site.states() == [BACK] * 2


@pytest.mark.parametrize("how", ["cancel", "remove"])
def test_leaving_a_holiday_with_holidays_off(tmp_path: Path, how: str) -> None:
    site = _site(tmp_path, rooms=2)
    _away(site, end=20)
    site.run(70)
    site.options["enable_holidays"] = False
    site.boot()
    if how == "cancel":
        site.ask("holiday/cancel", holiday_id="away")
    else:
        _away(site, end=20, room_ids=["r2"])
    site.run(5)
    assert site.states()[:2] == [BACK] * 2


def test_echo_after_a_contradicting_read_is_not_a_proof(tmp_path: Path) -> None:
    site = _site(tmp_path, heads=1)
    _away(site)
    site.run(70)
    head = site.heads["r1h0"]
    head.lose_writes = head.lying_echo = True
    while not site.store.transitions():
        site.step()
    site.now += 15
    site.coord.tick()  # asks for a read, which shows the holiday
    site.radio()
    head.cache = {"programming_operation_mode": "schedule", "occupied_heating_setpoint": 19.0}
    site.report(head)  # the echo of another lost write, before the next pass
    site.step()
    assert site.store.transitions() != []
    head.lose_writes = False
    site.run(20)
    assert site.states() == [BACK]


def test_hold_and_what_it_takes_over_share_one_save(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    site = _site(tmp_path, enable_holds=True)
    _away(site)
    site.run(120)
    assert site.store.transitions() != []
    site.wall = START + timedelta(hours=2, seconds=30)
    images = _disk_images(site, lambda: site.hold(hours=3), monkeypatch)
    assert "holds" in json.loads(images[0][0])
    assert all("transitions" not in json.loads(image) for image, _states in images)


def test_nothing_is_written_while_a_request_writes_the_room(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    site.coord._room_jobs[threading.current_thread()] = "r1"
    site.published.clear()
    site.run(60)
    assert site.sets() == []
    site.coord._room_jobs.clear()
    site.run(2)
    assert site.states() == [BACK] * 2


def test_missed_end_leaves_as_soon_as_the_heads_are_listed(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    site.wall += timedelta(hours=1)
    site.published.clear()
    site.boot()
    assert len({t for t, _b in site.sets()}) == 2  # no tick needed


def _no_space() -> None:
    raise OSError("no space left")


def test_start_waiting_for_the_disk_does_not_restart_the_previous_return(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    site = _site(tmp_path, reconcile_drift=True)
    _away(site, "a")
    _away(site, "b", start=2, end=8, temperature=8.0)
    site.run(110)
    site.published.clear()
    monkeypatch.setattr(site.store, "_write", _no_space)
    site.run(40)
    assert site.states() == [BACK] * 2
    assert len(site.sets()) == 16  # seven days and the mode, once per head
    assert site.store.transitions() == []


@pytest.mark.parametrize("other_offline", [False, True])
def test_dial_turned_after_a_confirmed_request_is_kept(tmp_path: Path, other_offline: bool) -> None:
    """The head is read back at once, even while the request still waits for another one."""
    site = _site(tmp_path, setpoint_timeout_s=1.0)
    _away(site, end=20)
    site.run(70)
    head, other = site.heads.values()
    if other_offline:
        site.online(other, False)
    site.published.clear()
    site.inject(
        "danfoss-rooms/bridge/request/room/set-mode",
        {"room_id": "r1", "mode": "manual", "setpoint": 18.0},
    )
    job = site.coord._jobs[-1]
    deadline = time.monotonic() + 5
    while (head.setpoint != 18.0 or not site.pending) and job.is_alive():
        assert time.monotonic() < deadline
        site.radio()
        time.sleep(0.01)
    site.run(0.5)
    assert job.is_alive() or not other_offline
    head.setpoint = head.cache["occupied_heating_setpoint"] = 21.0
    site.report(head)
    job.join(timeout=5)
    site.run(30)
    assert head.setpoint == 21.0
    assert len([t for t, _b in site.sets() if head.name in t]) == 1  # not once more by the follower
    site.online(other, True)
    site.run(10)
    assert (other.mode, other.setpoint) == ("setpoint", 18.0)
    assert site.store.transitions() == []


def test_echo_of_a_lost_request_is_not_a_dial(tmp_path: Path) -> None:
    site = _site(tmp_path, heads=1)
    _away(site)
    _away(site, "colder", start=1.5, end=4, temperature=8.0)
    site.run(80)
    head = site.heads["r1h0"]
    head.lose_writes = head.lying_echo = True
    site.run(15)  # the head never took the second holiday
    site.ask("room/set-mode", room_id="r1", mode="manual", setpoint=18.0)
    site.run(20)
    assert site.states() == [HOLIDAY]
    head.lose_writes = False
    site.run(20)
    assert site.states() == [("setpoint", 18.0)]


@pytest.mark.parametrize("action", ["set-mode", "set-schedule"])
def test_request_that_cannot_be_stored_is_refused(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, action: str
) -> None:
    site = _site(tmp_path)
    _away(site, end=20)
    site.run(70)
    site.published.clear()
    monkeypatch.setattr(site.store, "_write", _no_space)
    body = {"mode": "manual", "setpoint": 18.0, "days": DAYS, "comfort": 20.0, "setback": 15.0}
    reply = site.ask(f"room/{action}", room_id="r1", **body)
    assert "cannot be stored" in reply["error"]
    site.run(5)
    assert site.sets() == []
    room = site.store.get("r1")
    assert room.desired["mode"] == "holiday" and room.schedule["comfort"] == 19.0


def test_refused_hold_leaves_the_return_owed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    site = _site(tmp_path, enable_holds=True)
    _away(site)
    site.run(120)
    assert site.store.transitions() != []
    with monkeypatch.context() as patch:
        patch.setattr(site.store, "_write", _no_space)
        assert "cannot be stored" in site.hold(hours=3)["error"]
    assert site.store.transitions() != []


# --- a room already back on its schedule when the holiday ends ------------------------------------


@pytest.mark.parametrize("fault", ["offline", "lost"])
def test_second_request_missed_by_a_head_is_made_up_at_the_end(tmp_path: Path, fault: str) -> None:
    """Manual, then schedule again, during the holiday: only the first one was followed."""
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    site.ask("room/set-mode", room_id="r1", mode="manual", setpoint=15.0)
    site.run(5)
    assert site.store.transitions() == []
    late = site.heads["r1h1"]
    if fault == "offline":
        site.online(late, False)
    else:
        late.lose_writes = True
    site.ask("room/set-mode", room_id="r1", mode="schedule")
    if fault == "offline":
        site.online(late, True)
    late.lose_writes = False
    site.run(20)
    assert (late.mode, late.setpoint) == ("setpoint", 15.0)
    site.run(40)
    assert (late.mode, late.setpoint) == BACK
    assert site.heads["r1h0"].mode == "schedule"
    assert site.store.transitions() == []


def _stored_by_an_older_version(site: Site) -> None:
    data = json.loads(site.path.read_text())
    data.pop("transitions", None)
    site.path.write_text(json.dumps(data))


@pytest.mark.parametrize("back", ["before", "after"])
def test_request_missed_under_an_older_version_is_made_up_at_the_end(
    tmp_path: Path, back: str
) -> None:
    """The file of an older version tells nothing of the heads that missed a request."""
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    late = site.heads["r1h1"]
    site.online(late, False)
    site.ask("room/set-mode", room_id="r1", mode="schedule")
    site.run(2)
    _stored_by_an_older_version(site)
    site.boot()
    if back == "before":
        site.online(late, True)
    site.run(60)
    if back == "after":
        assert _transition(site)["heads_owed"] == ["0xr1h1"]
        site.online(late, True)
        site.run(5)
    assert site.states() == [BACK] * 2
    assert site.store.transitions() == []


def test_end_writes_nothing_to_heads_already_on_their_schedule(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    site.ask("room/set-mode", room_id="r1", mode="schedule")
    site.run(5)
    head = site.heads["r1h0"]
    head.setpoint = head.cache["occupied_heating_setpoint"] = 22.0
    site.report(head)  # a dial turned since
    site.published.clear()
    site.run(60)
    assert site.sets() == []
    assert site.states() == [("schedule", 22.0), BACK]
    assert site.store.get_holiday("away").active is False


def test_end_keeps_following_a_return_already_owed(tmp_path: Path) -> None:
    """The room is on its schedule and a head still owes it: same change, same start."""
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    site.online(site.heads["r1h1"], False)
    site.ask("room/set-mode", room_id="r1", mode="schedule")
    site.run(5)
    since = _transition(site)["since"]
    site.run(60)
    seen = _transition(site)
    assert (seen["since"], seen["heads_owed"], seen["overdue"]) == (since, ["0xr1h1"], True)
    site.online(site.heads["r1h1"], True)
    site.run(5)
    assert site.states() == [BACK] * 2


def _back_early(site: Site) -> None:
    """Holiday running, then manual and schedule asked: only the first request is followed."""
    site.run(70)
    site.ask("room/set-mode", room_id="r1", mode="manual", setpoint=15.0)
    site.run(5)


@pytest.mark.parametrize("how", ["remove", "postpone", "cancel"])
def test_request_missed_is_made_up_when_the_room_leaves_early(tmp_path: Path, how: str) -> None:
    site = _site(tmp_path, rooms=2)
    _away(site, end=20)
    _back_early(site)
    late = site.heads["r1h1"]
    site.online(late, False)
    site.ask("room/set-mode", room_id="r1", mode="schedule")
    site.online(late, True)
    if how == "remove":
        assert _away(site, end=20, room_ids=["r2"])["status"] == "ok"
    elif how == "postpone":
        assert _away(site, start=30, end=40)["status"] == "ok"
    else:
        site.ask("holiday/cancel", holiday_id="away")
    site.run(5)
    assert (late.mode, late.setpoint) == BACK
    assert site.store.transitions() == []


def test_setpoint_asked_during_the_holiday_does_not_come_back_at_its_end(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site, end=3)
    site.run(70)
    site.ask("room/set-mode", room_id="r1", mode="schedule")
    site.run(5)
    site.ask("room/set-setpoint", room_id="r1", setpoint=14.0)
    for head in site.heads.values():  # the next change of the schedule
        head.setpoint = head.cache["occupied_heating_setpoint"] = 16.0
        site.report(head)
    late = site.heads["r1h1"]
    late.mode = late.cache["programming_operation_mode"] = "setpoint"
    site.report(late)
    site.published.clear()
    site.run(120)
    assert site.states() == [("schedule", 16.0)] * 2  # after 17:00
    assert all("r1h1" in t for t, _b in site.sets())
    assert "setpoint" not in site.store.get("r1").desired


def test_restart_across_the_end_keeps_a_dial(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    site.ask("room/set-mode", room_id="r1", mode="schedule")
    site.run(5)
    head = site.heads["r1h0"]
    head.setpoint = head.cache["occupied_heating_setpoint"] = 22.0
    site.wall += timedelta(hours=1)
    site.published.clear()
    site.boot()
    site.run(5)
    assert site.sets() == [] and site.store.transitions() == []
    assert site.states() == [("schedule", 22.0), BACK]


def test_echo_of_a_missed_request_is_read_at_the_end(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    _back_early(site)
    late = site.heads["r1h1"]
    late.lose_writes = late.lying_echo = True
    site.ask("room/set-mode", room_id="r1", mode="schedule")
    late.lose_writes = False
    site.run(60)
    assert (late.mode, late.setpoint) == BACK
    assert site.store.transitions() == []


def test_request_while_the_heads_are_checked_wins(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    site.ask("room/set-mode", room_id="r1", mode="schedule")
    site.run(5)
    late = site.heads["r1h1"]
    site.online(late, False)
    site.run(46)
    assert "check" in site.store.transition("r1").heads.values()
    assert _transition(site)["heads_owed"] == ["0xr1h1"]
    site.boot()  # kept across a restart
    assert "check" in site.store.transition("r1").heads.values()
    assert _transition(site)["heads_owed"] == ["0xr1h1"]
    site.ask("room/set-mode", room_id="r1", mode="manual", setpoint=18.0)
    site.online(late, True)
    site.run(5)
    assert site.states() == [("setpoint", 18.0)] * 2
    assert site.store.transitions() == []


def test_head_on_the_wrong_programme_is_made_up(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    late = site.heads["r1h1"]
    site.ask("room/set-mode", room_id="r1", mode="schedule")
    site.run(5)
    site.store.update_desired("r1", {"preheat": True})
    site.published.clear()
    site.run(60)
    assert {t.split("/")[1] for t, _b in site.sets()} == {"r1h0", late.name}
    assert late.mode == "schedule_with_preheat"


def test_only_the_head_that_missed_the_request_is_written(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    _back_early(site)
    head, late = site.heads.values()
    site.online(late, False)
    site.ask("room/set-mode", room_id="r1", mode="schedule")
    site.online(late, True)
    head.setpoint = head.cache["occupied_heating_setpoint"] = 22.0
    site.report(head)
    site.published.clear()
    site.run(60)
    assert site.states() == [("schedule", 22.0), BACK]
    assert {t.split("/")[1] for t, _b in site.sets()} == {late.name}


def test_end_adds_a_head_to_a_return_already_owed(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    head, late = site.heads.values()
    site.online(late, False)
    site.ask("room/set-mode", room_id="r1", mode="schedule")
    site.run(5)
    since = _transition(site)["since"]
    head.mode = head.cache["programming_operation_mode"] = "setpoint"
    head.lose_writes = True
    site.report(head)
    site.run(50)
    seen = _transition(site)
    assert (seen["since"], seen["heads_owed"]) == (since, ["0xr1h0", "0xr1h1"])
    head.lose_writes = False
    site.online(late, True)
    site.run(10)
    assert [h.mode for h in site.heads.values()] == ["schedule"] * 2
    assert site.store.transitions() == []


def test_head_silent_or_offline_for_long_is_owed(tmp_path: Path) -> None:
    site = _site(tmp_path)
    _away(site)
    site.run(70)
    site.ask("room/set-mode", room_id="r1", mode="schedule")
    site.run(5)
    late = site.heads["r1h1"]
    site.online(late, False)
    site.published.clear()
    site.run(55)
    assert site.sets() == []
    site.run(20)
    assert list(site.store.transition("r1").heads.values()) == ["returned", "owed"]
    site.online(late, True)
    site.run(5)
    assert site.states() == [BACK] * 2


def _checked(tmp_path: Path, **options: Any) -> tuple[Site, Any, Any]:
    """A room back on its schedule during its holiday, with the dial of its first head turned."""
    site = _site(tmp_path, **options)
    _away(site)
    site.run(70)
    site.ask("room/set-mode", room_id="r1", mode="schedule")
    site.run(5)
    head, other = list(site.heads.values())[:2]
    head.setpoint = head.cache["occupied_heating_setpoint"] = 22.0
    site.report(head)
    site.published.clear()
    return site, head, other


def _gets(site: Site, name: str = "") -> int:
    return len([t for t, _b in site.published if t.endswith(f"{name}/get")])


def test_head_without_a_known_state_is_read_before_anything(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    site, head, _other = _checked(tmp_path)
    site.wall += timedelta(hours=1)
    with monkeypatch.context() as patch:
        patch.setattr(site, "report", lambda _head: None)  # Zigbee2MQTT retains no state
        site.boot()
    site.run(20)
    assert _gets(site, "r1h0") >= 1
    assert site.sets() == [] and head.setpoint == 22.0
    assert site.store.transitions() == []


def test_short_absence_after_a_long_check_writes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    site, head, _other = _checked(tmp_path)
    radio = site.radio
    with monkeypatch.context() as patch:
        patch.setattr(site, "radio", site.pending.clear)  # no read is answered
        site.run(100)
        assert _transition(site)["overdue"] is True
        site.online(head, False)
        site.step()
        site.online(head, True)
        site.run(1)
    assert site.radio == radio
    site.run(10)
    assert site.sets() == [] and head.setpoint == 22.0
    assert site.store.transitions() == []


def test_checks_are_spread(tmp_path: Path) -> None:
    site = _site(tmp_path, rooms=5)
    _away(site)
    site.run(70)
    for room in site.rooms:
        site.ask("room/set-mode", room_id=room, mode="schedule")
    site.run(44)
    most = 0
    for _ in range(40):
        site.published.clear()
        site.step()
        most = max(most, _gets(site))
        assert site.sets() == []
    assert 1 <= most <= 4
    assert site.store.transitions() == []


def test_checks_do_not_delay_the_writes(tmp_path: Path) -> None:
    site = _site(tmp_path, rooms=5)
    _away(site)
    site.run(70)
    *checked, last = site.rooms
    for room in checked:
        site.ask("room/set-mode", room_id=room, mode="schedule")
    site.run(44)
    for _ in range(40):
        site.published.clear()
        site.step()
        if site.sets():
            break
    assert _gets(site) == 4  # in the same pass as the writes
    assert {t.split("/")[1] for t, _b in site.sets()} == {f"{last}h0", f"{last}h1"}
