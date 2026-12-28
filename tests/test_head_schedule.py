"""Head <-> cloud weekly-schedule divergence: verdict, tunnel reader and the bridge audit loop.

Synthetic data only: device ids ``head-*``, gateway ``gw-1``, no real key or name.
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from pydanfoss_cloud import bridge_daemon
from pydanfoss_cloud import head_schedule as hs
from pydanfoss_cloud.bridge_daemon import (
    BridgeConfig,
    async_run_bridge,
    build_arg_parser,
    load_bridge_config,
)
from pydanfoss_cloud.decode import DanfossDevice
from pydanfoss_cloud.keys import GatewayKey

WEEKDAY = [{"start": "08:00", "end": "18:00"}]
CLOUD_DAYS = {d: (WEEKDAY if d not in ("sat", "sun") else []) for d in hs.DAYS}


def _tr(*pairs: tuple[str, float]) -> list[dict[str, Any]]:
    return [{"h": h, "c": c} for h, c in pairs]


def _head_week(comfort: float = 20.0, setback: float = 17.0) -> dict[str, list[dict[str, Any]]]:
    work = _tr(("00:00", setback), ("08:00", comfort), ("18:00", setback))
    return {d: (work if d not in ("sat", "sun") else _tr(("00:00", setback))) for d in hs.DAYS}


def _flat(c: float) -> dict[str, list[dict[str, Any]]]:
    return {d: _tr(("00:00", c)) for d in hs.DAYS}


def _entry(
    days: dict[str, Any] | None = None,
    *,
    mode: str = "at_home",
    holiday: float | None = 5.0,
    head_preheat: bool | None = False,
    cloud_preheat: bool | None = False,
    source: int = 0,
    current: float = 17.0,
) -> dict[str, Any]:
    return {
        "status": "ok",
        "name": "Head A",
        "read_at": "2026-12-21T10:00:00+01:00",
        "head": {
            "days": days if days is not None else _head_week(),
            "programming_mode": 1,
            "preheat": head_preheat,
            "setpoint_source": source,
            "current_setpoint": current,
        },
        "cloud": {
            "target": {"type": "room", "id": "room-1"},
            "days": CLOUD_DAYS,
            "comfort": 20.0,
            "setback": 17.0,
            "holiday_setpoint": holiday,
            "mode": mode,
            "preheat": False,
            "preheat_setting": cloud_preheat,
        },
    }


# --- pure normalisation --------------------------------------------------------------------------


def test_head_week_carries_previous_day_and_merges() -> None:
    days = {d: [] for d in hs.DAYS}
    days["sun"] = _tr(("22:00", 16.0))
    days["mon"] = _tr(("08:00", 20.0), ("08:00", 21.0), ("18:00", 16.0), ("20:00", 16.0))
    week = hs.head_week_segments(days)
    assert week is not None
    # Monday starts on Sunday's last setpoint (the week wraps); same-minute overwrite + merge.
    assert week["mon"] == [(0, 16.0), (480, 21.0), (1080, 16.0)]
    assert week["tue"] == [(0, 16.0)]  # empty day: carried from Monday
    days["wed"] = _tr(("00:00", 17.0), ("08:00", 20.0), ("08:00", 17.0))
    assert hs.head_week_segments(days)["wed"] == [(0, 17.0)]  # type: ignore[index]
    assert hs.head_week_segments({d: [] for d in hs.DAYS}) is None
    assert hs.head_week_segments({"mon": []}) is None


def test_cloud_day_segments_and_describe() -> None:
    segs = hs.cloud_day_segments(
        [{"start": "17:00", "end": "24:00"}, {"start": "00:00", "end": "06:00"}], 20.0, 16.0
    )
    assert segs == [(0, 20.0), (360, 16.0), (1020, 20.0)]
    assert hs.describe(segs) == "00:00 20 · 06:00 16 · 17:00 20"
    assert hs.segments_equal([(0, 20.0)], [(0, 20.1)])
    assert not hs.segments_equal([(0, 20.0)], [(0, 20.5)])
    assert not hs.segments_equal([(0, 20.0)], [(0, 20.0), (60, 17.0)])
    assert hs.summarize_days({"mon": "a", "tue": "a", "sat": "b"}) == "mon, tue: a; sat: b"


# --- verdicts ------------------------------------------------------------------------------------


def test_match_and_preheat_same() -> None:
    v = hs.compare_entry(_entry())
    assert v.status == hs.VERDICT_MATCH and v.days == [] and v.preheat_differs is False


def test_flat_21_week_differs_even_without_slots() -> None:
    v = hs.compare_entry(_entry(_flat(21.0)))
    assert v.status == hs.VERDICT_DIFFERS
    assert v.days == list(hs.DAYS)  # weekend 17 flat in the cloud, 21 in the head
    assert v.head["mon"] == "00:00 21"
    assert v.cloud["mon"] == "00:00 17 · 08:00 20 · 18:00 17"


def test_flat_5_week_outside_holiday_differs() -> None:
    assert hs.compare_entry(_entry(_flat(5.0))).status == hs.VERDICT_DIFFERS


def test_holiday_mode_kept_by_flat_week_or_override() -> None:
    assert hs.compare_entry(_entry(_flat(5.0), mode="holiday")).status == hs.VERDICT_HOLIDAY
    v = hs.compare_entry(_entry(mode="holiday_sat", source=hs.SOURCE_EXTERNAL, current=5.0))
    assert v.status == hs.VERDICT_HOLIDAY


def test_holiday_mode_not_applied() -> None:
    v = hs.compare_entry(_entry(mode="holiday"))
    assert v.status == hs.VERDICT_HOLIDAY_NOT_APPLIED
    assert v.reason == "holiday at 5 °C" and "08:00 20" in v.head["mon"]
    # An override at another temperature does not count as the holiday.
    v = hs.compare_entry(_entry(mode="holiday", source=hs.SOURCE_EXTERNAL, current=20.0))
    assert v.status == hs.VERDICT_HOLIDAY_NOT_APPLIED


def test_holiday_mode_without_setpoint_is_unknown_unless_home_gives_it() -> None:
    entry = _entry(_flat(5.0), mode="holiday", holiday=None)
    assert hs.compare_entry(entry).status == hs.VERDICT_UNKNOWN
    v = hs.compare_entry(entry, {"active": True, "temperature": 5.0})
    assert v.status == hs.VERDICT_HOLIDAY


def test_home_holiday_kept_or_room_outside_it() -> None:
    home = {"active": True, "temperature": 5.0}
    # Cloud mode still at_home, head flat at the holiday: kept, no alarm.
    assert hs.compare_entry(_entry(_flat(5.0)), home).status == hs.VERDICT_HOLIDAY
    # A room the home holiday may not cover runs its week: compared with it as usual.
    assert hs.compare_entry(_entry(), home).status == hs.VERDICT_MATCH
    assert hs.compare_entry(_entry(), {"active": False}).status == hs.VERDICT_MATCH


def test_holiday_lifecycle_as_seen_on_real_heads() -> None:
    """Holiday start: real week + override at 5 °C; an hour later the gateway's flat 5 °C week;
    after the exit the cloud is back at_home and a flat week left in a head is a drift."""
    start = _entry(mode="holiday", source=hs.SOURCE_EXTERNAL, current=5.0)
    assert hs.compare_entry(start).status == hs.VERDICT_HOLIDAY
    flat = _entry(_flat(5.0), mode="holiday", source=1, current=5.0)
    assert hs.compare_entry(flat).status == hs.VERDICT_HOLIDAY
    after = _entry(_flat(5.0), source=1, current=5.0)
    assert hs.compare_entry(after, {"active": False}).status == hs.VERDICT_DIFFERS
    assert hs.compare_entry(_entry(_flat(21.0), source=1)).status == hs.VERDICT_DIFFERS


def test_home_holiday_record_wins_over_the_device_label() -> None:
    ended = {
        "active": False,
        "temperature": 5.0,
        "end": "2026-12-21T06:00:00+01:00",
        "record": True,
    }
    # Holiday over, device record still labelled "holiday", head left on the flat week: a drift.
    v = hs.compare_entry(_entry(_flat(5.0), mode="holiday", source=1, current=5.0), ended)
    assert v.status == hs.VERDICT_DIFFERS
    assert v.reason == "holiday ended, head still on holiday week"
    # Same, back on its real week: a match, the stale label is ignored.
    assert hs.compare_entry(_entry(mode="holiday"), ended).status == hs.VERDICT_MATCH
    # Stale label and no usable cloud week: unknown, never "holiday".
    bare = _entry(_flat(5.0), mode="holiday")
    bare["cloud"]["comfort"] = None
    assert hs.compare_entry(bare, ended).status == hs.VERDICT_UNKNOWN
    # Home holiday active, device still at_home, head on the flat week: kept.
    active = {"active": True, "temperature": 5.0}
    assert hs.compare_entry(_entry(_flat(5.0)), active).status == hs.VERDICT_HOLIDAY
    # No home record (older bridge), or one whose state is unknown: the label decides.
    assert hs.compare_entry(_entry(_flat(5.0), mode="holiday")).status == hs.VERDICT_HOLIDAY
    unknown = {"active": None, "temperature": 5.0}
    assert hs.compare_entry(_entry(mode="holiday"), unknown).status == (
        hs.VERDICT_HOLIDAY_NOT_APPLIED
    )


END = "2026-12-21T06:00:00+01:00"  # synthetic holiday end
AFTER = hs.parse_time("2026-12-21T12:00:00+01:00")


def _ended(end: Any = END, record: bool = True) -> dict[str, Any]:
    return {"active": False, "temperature": 5.0, "end": end, "record": record}


def _read(entry: dict[str, Any], read_at: str) -> dict[str, Any]:
    entry["read_at"] = read_at
    return entry


def test_holiday_exit_timing() -> None:
    # Read during the holiday, judged after its end: the week was right then.
    during = _read(_entry(_flat(5.0), source=1), "2026-12-20T15:00:00+01:00")
    v = hs.compare_entry(during, _ended(), AFTER)
    assert v.status == hs.VERDICT_UNKNOWN and v.reason == "read before the holiday ended"
    # Read 30 min after the end: the gateway may not have pushed the real week back yet.
    early = _read(_entry(_flat(5.0), source=1), "2026-12-21T06:30:00+01:00")
    assert hs.compare_entry(early, _ended(), AFTER).status == hs.VERDICT_UNKNOWN
    # Read 3 h after the end, still flat: the exit failed for this head.
    late = _read(_entry(_flat(5.0), source=1), "2026-12-21T09:00:00+01:00")
    v = hs.compare_entry(late, _ended(), AFTER)
    assert v.status == hs.VERDICT_DIFFERS
    assert v.reason == "holiday ended, head still on holiday week"
    # Read 3 h after the end, back on its real week: a match.
    ok = _read(_entry(), "2026-12-21T09:00:00+01:00")
    assert hs.compare_entry(ok, _ended(), AFTER).status == hs.VERDICT_MATCH
    # An unreadable read time after an end: never judged.
    assert hs.compare_entry(_read(_entry(), "?"), _ended(), AFTER).status == hs.VERDICT_UNKNOWN


def test_holiday_end_unknown_is_no_false_alarm() -> None:
    late = _read(_entry(_flat(5.0), source=1), "2026-12-21T09:00:00+01:00")
    # The record is there but its end cannot be read: a holiday-like week is unknown.
    v = hs.compare_entry(late, _ended(end=None), AFTER)
    assert v.status == hs.VERDICT_UNKNOWN and v.reason == "holiday end unknown"
    # An end still ahead (planned holiday): not an ended holiday, the end is not used.
    ahead = _ended(end="2027-01-03T00:00:00+01:00")
    assert hs.compare_entry(late, ahead, AFTER).status == hs.VERDICT_UNKNOWN
    # No record at all: no holiday known, a flat 5 °C week is an ordinary drift.
    v = hs.compare_entry(late, _ended(end=None, record=False), AFTER)
    assert v.status == hs.VERDICT_DIFFERS and v.reason == "schedule differs"
    # A head on its real week is not affected by an unknown end.
    ok = _read(_entry(), "2026-12-21T09:00:00+01:00")
    assert hs.compare_entry(ok, _ended(end=None), AFTER).status == hs.VERDICT_MATCH


# --- last week of a holiday: the head's week is a rolling one ---------------------------------


@pytest.fixture
def paris(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """The site's local time, whatever the machine's: weekdays and the end are local."""
    monkeypatch.setenv("TZ", "Europe/Paris")
    time.tzset()
    yield
    monkeypatch.undo()
    time.tzset()


def _running(end: Any) -> dict[str, Any]:
    return {"active": True, "temperature": 5.0, "end": end, "record": True}


def _held(**other: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """A week at the holiday setpoint, but for the days given."""
    return {**_flat(5.0), **other}


def _at(days: dict[str, Any], read_at: str, mode: str = "holiday") -> dict[str, Any]:
    return _read(_entry(days, mode=mode, source=1, current=5.0), read_at)


SETBACK = [{"h": "00:00", "c": 17.0}]
MONDAY = "2026-12-28T03:00:00+01:00"
SUNDAY_MIDNIGHT = "2027-01-03T00:00:00+01:00"


@pytest.mark.usefixtures("paris")
@pytest.mark.parametrize("mode", ["holiday", "at_home"])
def test_last_week_of_a_holiday_is_kept(mode: str) -> None:
    # Ends Sunday 00:00, read the Monday before: Sunday already holds the normal week.
    entry = _at(_held(sun=SETBACK), MONDAY, mode)
    v = hs.compare_entry(entry, _running(SUNDAY_MIDNIGHT))
    assert v.status == hs.VERDICT_HOLIDAY
    # Two days left: every day from Saturday on is the normal week, across the week's wrap.
    entry = _at(_held(sat=SETBACK, sun=SETBACK, mon=SETBACK, tue=SETBACK), "2026-12-31T09:00", mode)
    assert hs.compare_entry(entry, _running("2027-01-02T00:00")).status == hs.VERDICT_HOLIDAY


@pytest.mark.usefixtures("paris")
def test_last_week_head_heating_during_the_holiday_is_reported() -> None:
    home = _running(SUNDAY_MIDNIGHT)
    heats = [{"h": "00:00", "c": 5.0}, {"h": "08:00", "c": 20.0}, {"h": "18:00", "c": 5.0}]
    v = hs.compare_entry(_at(_held(wed=heats, sun=SETBACK), MONDAY), home)
    assert v.status == hs.VERDICT_HOLIDAY_NOT_APPLIED and "08:00 20" in v.head["wed"]
    # The last day before the end, up to its last minute, and the day of the read.
    late = [{"h": "00:00", "c": 5.0}, {"h": "23:50", "c": 20.0}]
    for days in (_held(sat=late), _held(mon=late)):
        v = hs.compare_entry(_at(days, MONDAY), home)
        assert v.status == hs.VERDICT_HOLIDAY_NOT_APPLIED
    # Not labelled holiday: compared with its week, as before.
    v = hs.compare_entry(_at(_held(wed=heats), MONDAY, "at_home"), home)
    assert v.status == hs.VERDICT_DIFFERS


@pytest.mark.usefixtures("paris")
def test_holiday_ending_mid_day() -> None:
    home = _running("2027-01-03T12:00:00+01:00")
    resumes = [{"h": "00:00", "c": 5.0}, {"h": "12:00", "c": 17.0}]
    assert hs.compare_entry(_at(_held(sun=resumes), MONDAY), home).status == hs.VERDICT_HOLIDAY
    early = [{"h": "00:00", "c": 5.0}, {"h": "11:00", "c": 17.0}]
    v = hs.compare_entry(_at(_held(sun=early), MONDAY), home)
    assert v.status == hs.VERDICT_HOLIDAY_NOT_APPLIED
    # Between six and seven days left, a weekday counts twice: the rest of today, and its morning
    # next week.
    read = "2026-12-27T18:00:00+01:00"
    gap = [{"h": "00:00", "c": 5.0}, {"h": "13:00", "c": 20.0}, {"h": "17:00", "c": 5.0}]
    assert hs.compare_entry(_at(_held(sun=gap), read), home).status == hs.VERDICT_HOLIDAY
    for heats in (
        [{"h": "00:00", "c": 5.0}, {"h": "20:00", "c": 20.0}],
        [{"h": "00:00", "c": 5.0}, {"h": "08:00", "c": 20.0}, {"h": "10:00", "c": 5.0}],
    ):
        v = hs.compare_entry(_at(_held(sun=heats), read), home)
        assert v.status == hs.VERDICT_HOLIDAY_NOT_APPLIED


@pytest.mark.usefixtures("paris")
def test_whole_week_judged_when_the_end_is_unknown_or_over_a_week_away() -> None:
    entry = _at(_held(sun=SETBACK), MONDAY)
    ends = (None, "?", "2027-01-04T03:00:00+01:00", "2027-02-01T00:00:00+01:00")
    for end in ends:
        v = hs.compare_entry(entry, _running(end))
        assert v.status == hs.VERDICT_HOLIDAY_NOT_APPLIED, end
        assert hs.compare_entry(_at(_flat(5.0), MONDAY), _running(end)).status == hs.VERDICT_HOLIDAY
    assert hs.compare_entry(entry).status == hs.VERDICT_HOLIDAY_NOT_APPLIED  # older bridge


@pytest.mark.usefixtures("paris")
def test_running_holiday_that_cannot_be_judged_is_unknown() -> None:
    normal = _at(_head_week(), "2027-01-03T00:20:00+01:00")
    # Read after the end while the record still says running: the normal week may be right.
    assert hs.compare_entry(normal, _running(SUNDAY_MIDNIGHT)).status == hs.VERDICT_UNKNOWN
    # Not labelled holiday: its week is compared as usual.
    normal["cloud"]["mode"] = "at_home"
    assert hs.compare_entry(normal, _running(SUNDAY_MIDNIGHT)).status == hs.VERDICT_MATCH
    # ... unless some days are still the holiday's.
    mixed = _at(
        {**_head_week(), "sat": _tr(("00:00", 5.0))}, "2027-01-03T00:20:00+01:00", "at_home"
    )
    assert hs.compare_entry(mixed, _running(SUNDAY_MIDNIGHT)).status == hs.VERDICT_UNKNOWN
    # The end is known but not when the head was read.
    assert hs.compare_entry(_at(_head_week(), "?"), _running(SUNDAY_MIDNIGHT)).status == (
        hs.VERDICT_UNKNOWN
    )
    # A week never above the holiday needs neither.
    for read in ("?", "2027-01-03T00:20:00+01:00"):
        v = hs.compare_entry(_at(_flat(5.0), read), _running(SUNDAY_MIDNIGHT))
        assert v.status == hs.VERDICT_HOLIDAY


@pytest.mark.usefixtures("paris")
def test_last_week_in_local_days_across_time_zones_and_dst() -> None:
    # 23:30 UTC on Sunday is Monday 00:30 on site: Sunday is the day after the end.
    entry = _at(_held(sun=SETBACK), "2026-12-27T23:30:00+00:00")
    end_utc = "2027-01-02T23:00:00+00:00"
    assert hs.compare_entry(entry, _running(end_utc)).status == hs.VERDICT_HOLIDAY
    end_epoch = hs.parse_time(end_utc).timestamp()  # type: ignore[union-attr]
    assert hs.compare_entry(entry, _running(end_epoch)).status == hs.VERDICT_HOLIDAY
    # Clocks change on 2026-10-25 and 2027-03-28, inside the window: the end stays at local 00:00.
    for read, end in (
        ("2026-10-23T03:00:00+02:00", "2026-10-28T00:00:00+01:00"),
        ("2027-03-26T03:00:00+01:00", "2027-03-31T00:00:00+02:00"),
    ):
        entry = _at(_held(wed=SETBACK, thu=SETBACK), read)
        assert hs.compare_entry(entry, _running(end)).status == hs.VERDICT_HOLIDAY
        late = [{"h": "00:00", "c": 5.0}, {"h": "23:30", "c": 17.0}]
        v = hs.compare_entry(_at(_held(tue=late), read), _running(end))
        assert v.status == hs.VERDICT_HOLIDAY_NOT_APPLIED


def test_parse_time_and_holiday_end() -> None:
    assert hs.parse_time("2026-12-21T06:00:00+01:00") == hs.parse_time(1797829200)
    assert hs.parse_time(1797829200000) == hs.parse_time("1797829200")
    assert hs.parse_time("2026-12-21T06:00:00").tzinfo is not None  # type: ignore[union-attr]
    for bad in (None, True, "soon", 12, [1]):
        assert hs.parse_time(bad) is None
    assert hs.parse_time(AFTER) == AFTER
    assert hs.holiday_end({"endTime": 1797829200}) == hs.parse_time(1797829200)
    end = hs.holiday_end({"endDate": "2027-01-03", "endTime": "00:00"})
    assert end is not None and (end.year, end.month, end.day, end.hour) == (2027, 1, 3, 0)
    assert hs.holiday_end({"endDate": "03/01/2027", "endTime": "07:30"}).hour == 7  # type: ignore[union-attr]
    assert hs.holiday_end({"endDate": "2027/01/03"}).day == 3  # type: ignore[union-attr]
    assert hs.holiday_end({"endDate": "20270103", "endTime": "xx:yy"}).day == 3  # type: ignore[union-attr]
    for bad in (None, {}, {"endDate": ""}, {"endDate": "someday"}, "x"):
        assert hs.holiday_end(bad) is None


def test_skipped_and_unknown() -> None:
    assert hs.compare_entry(_entry(mode="manual")).status == hs.VERDICT_SKIPPED
    assert hs.compare_entry({"status": "unreadable"}).status == hs.VERDICT_UNKNOWN
    assert hs.compare_entry("junk").status == hs.VERDICT_UNKNOWN
    missing = _entry()
    del missing["head"]["days"]["sun"]
    assert hs.compare_entry(missing).status == hs.VERDICT_UNKNOWN
    bad = _entry()
    bad["head"]["days"]["mon"] = [{"h": "xx"}]
    assert hs.compare_entry(bad).status == hs.VERDICT_UNKNOWN
    no_cloud = _entry()
    no_cloud["cloud"]["comfort"] = None
    assert hs.compare_entry(no_cloud).status == hs.VERDICT_UNKNOWN
    no_days = _entry()
    no_days["cloud"]["days"] = None
    assert hs.compare_entry(no_days).status == hs.VERDICT_UNKNOWN
    odd = _entry()
    odd["cloud"]["comfort"] = "x"
    odd["cloud"]["setback"] = True
    assert hs.compare_entry(odd).status == hs.VERDICT_UNKNOWN


def test_head_not_running_a_schedule_never_matches() -> None:
    entry = _entry()
    entry["head"]["programming_mode"] = 0
    v = hs.compare_entry(entry)
    assert v.status == hs.VERDICT_DIFFERS and v.days == [] and "not running" in v.reason
    entry["head"]["programming_mode"] = 3
    assert hs.compare_entry(entry).status == hs.VERDICT_MATCH


def test_preheat_compared_alongside() -> None:
    v = hs.compare_entry(_entry(head_preheat=True, cloud_preheat=False))
    assert v.status == hs.VERDICT_MATCH and v.preheat_differs is True
    v = hs.compare_entry(_entry(head_preheat=None))
    assert v.preheat_differs is None


# --- reader --------------------------------------------------------------------------------------


def test_read_head_week(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []

    def read_standard(link: Any, dev_id: str, node_id: str) -> dict[str, Any] | None:
        return {
            "programming_mode": 3,
            "preheat": True,
            "setpoint_source": 0,
            "current_setpoint": 17,
        }

    def read_day(link: Any, dev_id: str, node_id: str, day: str) -> list[dict[str, Any]]:
        calls.append(day)
        return _tr(("00:00", 17.0))

    monkeypatch.setattr(hs.tunnel, "read_standard", read_standard)
    monkeypatch.setattr(hs.tunnel, "read_day", read_day)
    out = hs.read_head_week(object(), "head-1", "n1")
    assert out is not None and out["preheat"] is True and set(out["days"]) == set(hs.DAYS)
    assert calls == list(hs.tunnel.WEEKDAYS)

    monkeypatch.setattr(hs.tunnel, "read_day", lambda *a: None)
    assert hs.read_head_week(object(), "head-1", "n1") is None
    monkeypatch.setattr(hs.tunnel, "read_standard", lambda *a: None)
    assert hs.read_head_week(object(), "head-1", "n1") is None


def _dev(dev_id: str, *, gw: str | None = "gw-1", node: str | None = "n") -> DanfossDevice:
    return DanfossDevice(
        id=dev_id,
        name=f"Head {dev_id}",
        category="head",
        node_id=node,
        mesh_id=gw,
        mode="at_home",
        preheat=False,
        setpoints={"comfort": 20.0, "setback": 17.0, "holiday": 5.0},
        dps={"1": "true"} if dev_id == "head-2" else {"1": False},
    )


class _Link:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


def _client(group: tuple[str, str | None] | None = ("room-1", "pid")) -> SimpleNamespace:
    return SimpleNamespace(
        async_resolve_group=AsyncMock(return_value=group),
        async_get_schedule=AsyncMock(return_value={"days": CLOUD_DAYS}),
    )


async def test_audit_round_robin_and_entries(monkeypatch: pytest.MonkeyPatch) -> None:
    links: list[_Link] = []

    def open_link(gw: Any) -> _Link:
        links.append(_Link())
        return links[-1]

    week = {"days": _head_week(), "preheat": False, "setpoint_source": 0}
    monkeypatch.setattr(hs, "read_head_week", lambda link, d, n: dict(week))
    audit = hs.HeadScheduleAudit({"gw-1": object()}, open_link=open_link, clock=lambda: "T")
    devices = [_dev("head-2"), _dev("head-1"), _dev("head-x", gw="gw-9"), _dev("head-y", node=None)]
    devices.append(DanfossDevice(id="sensor-1", name="S", category="sensor"))
    assert [d.id for d in audit.candidates(devices)] == ["head-1", "head-2"]

    client = _client()
    e1 = await audit.step(client, devices)
    assert e1 is not None and e1["status"] == "ok" and e1["read_at"] == "T"
    assert e1["cloud"]["target"] == {"type": "room", "id": "room-1"}
    assert e1["cloud"]["comfort"] == 20.0 and e1["cloud"]["holiday_setpoint"] == 5.0
    assert e1["cloud"]["preheat_setting"] is False
    assert hs.compare_entry(e1).status == hs.VERDICT_MATCH
    await audit.step(_client(group=None), devices)
    assert set(audit.entries) == {"head-1", "head-2"}
    assert audit.entries["head-2"]["cloud"]["target"] == {"type": "device", "id": "head-2"}
    assert audit.entries["head-2"]["cloud"]["preheat_setting"] is True
    assert hs._bool_dp(1) is None
    assert all(link.closed for link in links)  # one link per read, closed after it
    assert await audit.step(client, []) is None


async def test_audit_failures_are_unreadable(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(gw: Any) -> Any:
        raise OSError("gateway down")

    audit = hs.HeadScheduleAudit({"gw-1": object()}, open_link=boom)
    entry = await audit.step(_client(), [_dev("head-1")])
    assert entry is not None and entry["status"] == "unreadable" and entry["error"] == "OSError"

    monkeypatch.setattr(hs, "read_head_week", lambda *a: None)
    audit = hs.HeadScheduleAudit({"gw-1": object()}, open_link=lambda gw: _Link())
    entry = await audit.step(_client(), [_dev("head-1")])
    assert entry is not None and entry["status"] == "unreadable" and entry["error"] == "no answer"

    monkeypatch.setattr(hs, "read_head_week", lambda *a: {"days": _head_week()})
    client = _client()
    client.async_get_schedule.side_effect = RuntimeError("cloud")
    entry = await audit.step(client, [_dev("head-1")])
    assert entry is not None and entry["status"] == "unreadable"
    assert entry["error"] == "cloud: RuntimeError" and "head" not in entry


# --- bridge loop --------------------------------------------------------------------------------


def _keys(monkeypatch: pytest.MonkeyPatch, value: Any) -> None:
    mock = (
        AsyncMock(side_effect=value)
        if isinstance(value, Exception)
        else AsyncMock(return_value=value)
    )
    monkeypatch.setattr(hs, "async_fetch_gateway_keys", mock)


async def _run_until(stop: asyncio.Event, task: asyncio.Task[None], done: Any) -> None:
    for _ in range(100):
        await asyncio.sleep(0.01)
        if done():
            break
    stop.set()
    await task


async def test_run_audit_publishes_entries(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(hs, "MIN_AUDIT_INTERVAL", 0)
    _keys(monkeypatch, {"gw-1": GatewayKey("gw-1", None, "k", "192.0.2.1")})
    monkeypatch.setattr(hs, "read_head_week", lambda *a: {"days": _head_week()})
    published: list[dict[str, Any]] = []
    stop = asyncio.Event()
    task = asyncio.create_task(
        hs.async_run_audit(
            _client(), [_dev("head-1")], published.append, stop, 0, open_link=lambda gw: _Link()
        )
    )
    await _run_until(stop, task, lambda: published)
    assert published[0]["head-1"]["status"] == "ok"
    json.dumps(published[0])  # the payload is plain JSON


async def test_run_audit_off_without_tinytuya_or_keys(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    published: list[Any] = []
    monkeypatch.setattr(hs, "tinytuya_available", lambda: False)
    await hs.async_run_audit(_client(), [], published.append, asyncio.Event())
    assert "tinytuya" in caplog.text and not any(r.levelname == "ERROR" for r in caplog.records)
    _keys(monkeypatch, {})
    await hs.async_run_audit(_client(), [], published.append, asyncio.Event(), open_link=_Link)
    _keys(monkeypatch, RuntimeError("x"))
    await hs.async_run_audit(_client(), [], published.append, asyncio.Event(), open_link=_Link)
    assert published == []
    assert isinstance(hs.tinytuya_available(), bool)


async def test_run_audit_step_failure_keeps_looping(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(hs, "MIN_AUDIT_INTERVAL", 0)
    monkeypatch.setattr(hs, "tinytuya_available", lambda: True)
    _keys(monkeypatch, {"gw-1": GatewayKey("gw-1", None, "k")})
    steps = 0

    async def failing_step(self: Any, client: Any, devices: Any) -> None:
        nonlocal steps
        steps += 1
        raise RuntimeError("step")

    monkeypatch.setattr(hs.HeadScheduleAudit, "step", failing_step)
    stop = asyncio.Event()
    task = asyncio.create_task(hs.async_run_audit(_client(), [], lambda e: None, stop, 0))
    await _run_until(stop, task, lambda: steps >= 2)
    assert steps >= 2


# --- daemon hook ---------------------------------------------------------------------------------


class _MemTransport:
    def __init__(self) -> None:
        self.published: list[tuple[str, str, bool]] = []

    def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
        self.published.append((topic, payload, retain))

    def subscribe(self, topic: str, callback: Any) -> None:
        return None


async def test_run_bridge_runs_the_audit_and_publishes(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, Any] = {}

    async def fake_audit(client: Any, fleet: Any, publish: Any, stop: Any, interval: int) -> None:
        seen["interval"] = interval
        publish({"head-1": {"status": "unreadable"}})
        await stop.wait()

    monkeypatch.setattr(bridge_daemon, "async_run_audit", fake_audit)
    client = SimpleNamespace(
        async_list_devices=AsyncMock(return_value=[]),
        async_list_rooms=AsyncMock(return_value=[]),
        async_get_homes=AsyncMock(return_value=[]),
        async_list_holidays=AsyncMock(return_value=[]),
        async_close=AsyncMock(),
    )
    transport = _MemTransport()
    stop = asyncio.Event()
    task = asyncio.create_task(
        async_run_bridge(
            BridgeConfig(head_schedule_audit=True, head_schedule_interval=1200),
            transport=transport,
            client=client,  # type: ignore[arg-type]
            stop_event=stop,
        )
    )
    for _ in range(100):
        await asyncio.sleep(0.01)
        if any(t.endswith("/bridge/head_schedules") for t, _, _ in transport.published):
            break
    stop.set()
    await task
    assert seen["interval"] == 1200
    topic, payload, retain = next(
        p for p in transport.published if p[0] == "danfoss2mqtt/bridge/head_schedules"
    )
    assert retain is True and json.loads(payload) == {"head-1": {"status": "unreadable"}}


async def test_run_bridge_without_audit_starts_none(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(bridge_daemon, "async_run_audit", AsyncMock(side_effect=AssertionError))
    client = SimpleNamespace(
        async_list_devices=AsyncMock(return_value=[]),
        async_close=AsyncMock(),
    )
    stop = asyncio.Event()
    task = asyncio.create_task(
        async_run_bridge(
            BridgeConfig(),
            transport=_MemTransport(),
            client=client,  # type: ignore[arg-type]
            stop_event=stop,
        )
    )
    await asyncio.sleep(0.05)
    stop.set()
    await task


def test_load_bridge_config_head_schedule_options(monkeypatch: pytest.MonkeyPatch) -> None:
    assert load_bridge_config(build_arg_parser().parse_args([])).head_schedule_audit is False
    cfg = load_bridge_config(
        build_arg_parser().parse_args(["--head-schedule-audit", "--head-schedule-interval", "1200"])
    )
    assert cfg.head_schedule_audit is True and cfg.head_schedule_interval == 1200
    monkeypatch.setenv("DANFOSS_HEAD_SCHEDULE_AUDIT", "true")
    assert load_bridge_config(build_arg_parser().parse_args([])).head_schedule_audit is True
    monkeypatch.setenv("DANFOSS_HEAD_SCHEDULE_AUDIT", "no")
    assert load_bridge_config(build_arg_parser().parse_args([])).head_schedule_audit is False
