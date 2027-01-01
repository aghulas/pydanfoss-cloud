"""Open window across a room, until every head is read back (simulated heads, no network)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from pydanfoss_cloud.bridge_daemon import _topic_matches
from pydanfoss_cloud.room_coordinator import RoomCoordinator
from pydanfoss_cloud.room_store import RoomStore

START = datetime(2027, 1, 12, 8, 0, tzinfo=UTC)


class Head:
    def __init__(self, name: str) -> None:
        self.name = name
        self.own = False  # its own detection
        self.external = False  # what ``window_open_external`` holds
        self.reachable = True
        self.lose_writes = False

    def state(self) -> str:
        return "open" if self.own else "external_open" if self.external else "closed"


class Site:
    """Broker, heads, clock, and a coordinator that can be restarted from its file."""

    def __init__(self, path: Path, heads: int = 2, rooms: int = 1, **options: Any) -> None:
        self.path = path / "rooms.json"
        self.now = 1000.0
        self.wall = START
        self.options: dict[str, Any] = {"propagate_window_open": True, **options}
        self.armed = tuple(f"r{i}" for i in range(1, rooms + 1))
        store = RoomStore(self.path)
        self.heads: dict[str, Head] = {}
        for room in self.armed:
            names = [f"{room}h{i}" for i in range(1, heads + 1)]
            self.heads.update({n: Head(n) for n in names})
            store.create(room, "zigbee2mqtt", members=[f"0x{n}" for n in names], room_id=room)
        self.writes: list[tuple[float, str, bool]] = []
        self.pending: list[tuple[str, dict[str, Any]]] = []
        self.boot()

    def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
        if topic.startswith("zigbee2mqtt/") and topic.endswith("/set"):
            name, body = topic.split("/")[1], json.loads(payload)
            self.pending.append((name, body))
            if "window_open_external" in body:
                self.writes.append((self.now, name, body["window_open_external"]))

    def subscribe(self, topic: str, callback: Any) -> None:
        self.subs.append((topic, callback))

    def inject(self, topic: str, payload: Any) -> None:
        for sub, callback in list(self.subs):
            if _topic_matches(sub, topic):
                callback(topic, json.dumps(payload))

    def boot(self, *, silent: tuple[str, ...] = ()) -> None:
        """(Re)start from the file; the heads in ``silent`` report nothing yet."""
        self.subs: list[tuple[str, Any]] = []
        self.pending.clear()
        self.store = RoomStore(self.path).load()
        self.coord = RoomCoordinator(
            self,
            self.store,
            armed_rooms=self.armed,
            tick_interval_s=0.0,
            relay_shadow=False,
            monotonic_fn=lambda: self.now,
            wall_clock_fn=lambda: self.wall,
            **self.options,
        )
        self.coord.start()
        self.inject(
            "zigbee2mqtt/bridge/devices",
            [
                {
                    "friendly_name": n,
                    "ieee_address": f"0x{n}",
                    "definition": {"vendor": "Danfoss", "model": "014G2461"},
                }
                for n in self.heads
            ],
        )
        for head in self.heads.values():
            self.online(head, head.reachable)
            if head.reachable and head.name not in silent:
                self.report(head)
        self.radio()

    def report(self, head: Head, **extra: Any) -> None:
        self.inject(f"zigbee2mqtt/{head.name}", {"window_open_internal": head.state(), **extra})

    def online(self, head: Head, value: bool) -> None:
        head.reachable = value
        self.inject(
            f"zigbee2mqtt/{head.name}/availability", {"state": "online" if value else "offline"}
        )

    def window(self, head: Head, is_open: bool) -> None:
        head.own = is_open
        self.report(head)
        self.radio()

    def radio(self) -> None:
        while self.pending:
            name, body = self.pending.pop(0)
            head = self.heads[name]
            if head.reachable and not head.lose_writes and "window_open_external" in body:
                head.external = body["window_open_external"]
                self.report(head)

    def run(self, minutes: float) -> None:
        for _ in range(int(minutes * 4)):
            self.now += 15.0
            self.wall += timedelta(seconds=15)
            self.coord.tick()
            self.radio()

    def sent(self, name: str) -> list[bool]:
        return [value for _t, head, value in self.writes if head == name]

    def stored(self) -> dict[str, Any]:
        return json.loads(self.path.read_text(encoding="utf-8")).get("windows", {})


@pytest.fixture
def site(tmp_path: Path) -> Site:
    return Site(tmp_path)


def _pair(site: Site) -> tuple[Head, Head]:
    return site.heads["r1h1"], site.heads["r1h2"]


# --- followed until read back --------------------------------------------------------------------


def test_normal_opening_costs_two_writes_and_leaves_no_trace(site: Site) -> None:
    source, other = _pair(site)
    site.window(source, True)
    assert other.external is True
    assert site.stored()["r1"]["heads"] == ["r1h2"]
    site.run(20)
    site.window(source, False)
    assert other.external is False
    site.run(600)
    assert site.sent("r1h2") == [True, False]
    assert site.sent("r1h1") == []
    assert site.stored() == {}


def test_head_offline_at_the_close_is_cleared_when_it_comes_back(site: Site) -> None:
    source, other = _pair(site)
    site.window(source, True)
    site.run(1)
    site.online(other, False)
    site.window(source, False)
    site.run(120)
    assert site.sent("r1h2") == [True]  # nothing sent to a head that is not there
    site.online(other, True)
    site.radio()
    assert other.external is False
    site.run(120)
    assert site.sent("r1h2") == [True, False]


def test_lost_open_is_sent_again(site: Site) -> None:
    source, other = _pair(site)
    other.lose_writes = True
    site.window(source, True)
    site.run(4)
    assert site.sent("r1h2") == [True]
    other.lose_writes = False
    site.run(2)
    assert other.external is True
    site.run(20)
    assert site.sent("r1h2") == [True, True]


def test_lost_close_is_sent_again_slowly_until_read_back(site: Site) -> None:
    source, other = _pair(site)
    site.window(source, True)
    other.lose_writes = True
    site.window(source, False)
    closed_at = site.now
    for _ in range(12 * 60):  # a head that talks every minute makes nothing faster
        site.run(1)
        site.report(other)
    sent = [t - closed_at for t, name, value in site.writes if name == "r1h2" and not value]
    assert sent[:4] == [0.0, 300.0, 1200.0, 4800.0]
    assert len(sent) <= 15
    other.lose_writes = False
    site.run(61)
    assert other.external is False
    count = len(site.writes)
    site.run(600)
    assert len(site.writes) == count


def test_a_state_known_before_the_close_proves_nothing(site: Site) -> None:
    """Zigbee2MQTT repeats the remembered "closed" of a head that has not reported open yet."""
    source, other = _pair(site)
    other.lose_writes = True
    site.window(source, True)
    site.window(source, False)
    site.report(other)
    other.external = True  # the opening got there after all, the close did not
    site.run(1)
    site.report(other)
    other.lose_writes = False
    site.run(5)
    assert other.external is False


def test_a_head_coming_and_going_is_not_flooded(site: Site) -> None:
    source, other = _pair(site)
    site.window(source, True)
    other.lose_writes = True
    site.window(source, False)
    for _ in range(40):
        site.online(other, False)
        site.run(0.25)
        site.online(other, True)
        site.run(0.25)
    times = [t for t, name, value in site.writes if name == "r1h2" and not value]
    assert len(times) >= 2
    assert all(b - a >= 300 for a, b in zip(times, times[1:], strict=False))


def test_a_covered_head_is_told_once_for_each_opening(site: Site) -> None:
    source, other = _pair(site)
    other.lose_writes = True
    site.report(other, radiator_covered=True)
    site.window(source, True)
    assert site.stored()["r1"]["heads"] == ["r1h2"]
    site.run(25)
    assert site.sent("r1h2") == [True]


def test_a_value_reported_once_is_not_imposed_again(site: Site) -> None:
    """Somebody clears the head while the window is still open: their choice."""
    source, other = _pair(site)
    site.window(source, True)
    assert site.stored()["r1"]["heads"] == ["r1h2"]
    other.external = False
    site.report(other)
    site.run(25)
    assert site.sent("r1h2") == [True]


def test_own_detection_of_a_driven_head(site: Site) -> None:
    """Never bounced back while it lasts, and not written again and again."""
    source, other = _pair(site)
    site.window(source, True)
    assert site.stored()["r1"]["heads"] == ["r1h2"]
    site.window(other, True)
    site.window(source, False)
    site.run(180)
    assert site.sent("r1h2") == [True, False]
    assert site.sent("r1h1") == []
    site.window(other, False)
    site.window(other, True)  # a new opening of its own
    assert site.sent("r1h1") == [True]


def test_own_detection_over_while_still_told_open(site: Site) -> None:
    """Back to ``external_open``, a head has ended its own detection: the next one counts."""
    source, other = _pair(site)
    site.window(source, True)
    site.window(other, True)
    other.lose_writes = True
    site.window(source, False)
    site.window(other, False)
    assert other.state() == "external_open"
    site.window(other, True)
    assert site.sent("r1h1") == [True]


def test_write_limit_delays_and_loses_nothing(tmp_path: Path) -> None:
    site = Site(tmp_path, heads=5, max_writes_per_tick=1, feed_load_mean=True)
    source, *others = site.heads.values()
    for head in site.heads.values():
        site.report(head, load_balancing_enable=True, load_estimate=100)
    site.coord._propagate_window_open = False  # noqa: SLF001 - only the tick sees the changes
    site.window(source, True)
    site.coord._propagate_window_open = True  # noqa: SLF001
    site.coord.tick()
    assert len(site.writes) == 1
    site.radio()
    site.run(2)
    assert [h.external for h in others] == [True] * 4
    site.coord._propagate_window_open = False  # noqa: SLF001
    site.window(source, False)
    site.coord._propagate_window_open = True  # noqa: SLF001
    site.run(2)
    assert [h.external for h in others] == [False] * 4


# --- cap ------------------------------------------------------------------------------------------


def test_cap_holds_with_lost_writes(site: Site) -> None:
    source, other = _pair(site)
    other.lose_writes = True
    site.window(source, True)
    site.run(240)
    opened = [t for t, name, value in site.writes if value]
    assert len(opened) == 3
    assert max(opened) - min(opened) < 1800
    assert site.sent("r1h2")[3] is False


def test_cap_holds_across_restarts(site: Site) -> None:
    source, other = _pair(site)
    site.window(source, True)
    site.run(20)
    site.boot()
    site.run(9)
    assert other.external is True
    site.run(2)
    assert other.external is False
    for silent in ((), ("r1h1",)):
        site.boot(silent=silent)  # the same opening does not start again
        site.run(5)
        site.report(source)
        site.run(60)
    assert site.sent("r1h2") == [True, False]
    site.window(source, False)
    assert site.stored() == {}
    site.window(source, True)
    assert other.external is True


# --- restart --------------------------------------------------------------------------------------


def test_window_closed_while_stopped_is_cleared_after_the_restart(site: Site) -> None:
    source, other = _pair(site)
    site.window(source, True)
    source.own = False
    site.boot()
    assert other.external is False
    site.run(600)
    assert site.sent("r1h2") == [True, False]


def test_close_owed_survives_a_restart(site: Site) -> None:
    source, other = _pair(site)
    site.window(source, True)
    site.online(other, False)
    site.window(source, False)
    site.boot()
    site.run(30)
    assert other.external is True
    site.online(other, True)
    site.radio()
    assert other.external is False


def test_restart_waits_for_the_head_that_saw_the_window(site: Site) -> None:
    source, other = _pair(site)
    site.window(source, True)
    site.run(5)
    site.boot(silent=("r1h1",))
    site.run(10)
    assert site.sent("r1h2") == [True]  # unknown is not closed
    site.report(source)
    site.run(5)
    assert site.sent("r1h2") == [True]
    site.boot(silent=("r1h1",))
    site.run(15)  # it never speaks: the cap ends it
    assert other.external is False


def test_restart_with_every_head_silent_sends_no_open(site: Site) -> None:
    """The window may have closed while stopped: only a report can send "open" again."""
    source, _other = _pair(site)
    site.window(source, True)
    site.boot(silent=("r1h1", "r1h2"))
    site.run(25)
    assert site.sent("r1h2") == [True]
    site.run(6)
    assert site.sent("r1h2") == [True, False]


@pytest.mark.parametrize("restarts", [1, 2])
def test_a_source_silent_since_the_restart_stops_blocking_at_the_cap(
    tmp_path: Path, restarts: int
) -> None:
    site = Site(tmp_path, heads=3)
    dead, second, third = site.heads.values()
    site.window(dead, True)
    for _ in range(restarts):
        site.boot(silent=("r1h1",))
        site.run(35)
    assert third.external is False
    site.window(second, True)
    assert third.external is True
    site.window(second, False)
    assert third.external is False
    # It speaks at last, and never closed: still the opening that reached the cap.
    site.writes.clear()
    dead.external = False
    site.report(dead)
    site.run(40)
    assert [w for w in site.writes if w[2]] == []
    site.window(dead, False)
    assert site.stored() == {}
    site.window(dead, True)
    assert (second.external, third.external) == (True, True)


def test_an_old_opening_does_not_extend_a_new_one(tmp_path: Path) -> None:
    site = Site(tmp_path, heads=3)
    old, second, third = site.heads.values()
    site.window(old, True)
    site.boot(silent=("r1h1",))
    site.run(35)
    site.online(old, False)
    site.window(second, True)
    assert third.external is True
    site.report(old)  # known open before it is known online: it is not told "open" itself
    site.online(old, True)
    assert site.sent("r1h1") == []
    site.window(second, False)
    assert third.external is False


def test_a_source_gone_from_zigbee2mqtt_ends_its_opening(tmp_path: Path) -> None:
    site = Site(tmp_path, heads=3)
    gone, second, third = site.heads.values()
    site.window(gone, True)
    del site.heads[gone.name]
    site.boot(silent=("r1h2", "r1h3"))
    site.run(1)
    assert (second.external, third.external) == (False, False)
    site.report(second)
    site.report(third)
    site.window(second, True)
    assert third.external is True


def test_a_choice_made_during_the_opening_survives_a_restart(site: Site) -> None:
    source, other = _pair(site)
    site.window(source, True)
    other.external = False
    site.report(other)
    site.boot()
    site.run(20)
    assert site.sent("r1h2") == [True]
    site.window(source, False)
    site.window(source, True)  # another opening is told again
    assert site.sent("r1h2") == [True, False, True]


@pytest.mark.parametrize("restart", [False, True])
def test_a_head_back_with_its_own_window_open_is_a_source(site: Site, restart: bool) -> None:
    source, other = _pair(site)
    site.window(source, True)
    site.online(other, False)
    site.window(source, False)
    site.run(5)
    other.own = True
    site.online(other, True)
    site.report(other)
    site.radio()
    assert source.external is True
    if restart:
        site.boot(silent=("r1h2",))
        site.run(1)
        site.report(other)
        site.run(10)
        assert source.external is True
    site.window(other, False)
    assert source.external is False
    assert site.sent("r1h1") == [True, False]


def test_external_open_reported_from_somebody_else_is_not_touched(site: Site) -> None:
    source, other = _pair(site)
    other.external = True
    site.report(other)
    site.boot()
    site.run(60)
    site.window(source, True)
    site.run(40)
    site.window(source, False)
    site.run(60)
    assert site.writes == []
    assert other.external is True


@pytest.mark.parametrize("closed", ["option", "room"])
def test_option_off_or_room_not_armed_writes_nothing_and_forgets(site: Site, closed: str) -> None:
    source, other = _pair(site)
    site.window(source, True)
    assert site.stored()["r1"]["heads"] == ["r1h2"]
    source.own = False
    armed = site.armed
    if closed == "option":
        site.options["propagate_window_open"] = False
    else:
        site.armed = ()
    site.boot()
    site.run(60)
    assert site.sent("r1h2") == [True]
    assert site.stored() == {}
    # Turned on again later: an ``external_open`` may by now be somebody else's.
    site.options["propagate_window_open"] = True
    site.armed = armed
    site.boot()
    site.run(60)
    assert site.sent("r1h2") == [True]
    assert other.external is True


def test_disarm_and_rearm_at_run_time_does_not_clear(tmp_path: Path) -> None:
    site = Site(tmp_path, allow_runtime_arming=True)
    site.armed = ()
    site.boot()
    site.inject("danfoss-rooms/bridge/request/room/arm", {"room_id": "r1"})
    source, other = _pair(site)
    site.window(source, True)
    assert site.stored()["r1"]["heads"] == ["r1h2"]
    site.inject("danfoss-rooms/bridge/request/room/disarm", {"room_id": "r1"})
    assert site.stored() == {}
    site.window(source, False)
    site.inject("danfoss-rooms/bridge/request/room/arm", {"room_id": "r1"})
    site.run(60)
    assert site.sent("r1h2") == [True]
    assert other.external is True


# --- store ----------------------------------------------------------------------------------------


def test_full_disk_opens_nothing_but_still_clears(
    site: Site, monkeypatch: pytest.MonkeyPatch
) -> None:
    source, other = _pair(site)

    def _full() -> None:
        raise OSError("no space left")

    with monkeypatch.context() as full:
        full.setattr(site.store, "_write", _full)
        site.window(source, True)
        site.run(2)
        assert site.writes == []
    site.run(1)
    assert other.external is True
    with monkeypatch.context() as full:
        full.setattr(site.store, "_write", _full)
        site.window(source, False)
        assert other.external is False
    site.run(1)
    assert site.stored() == {}


def test_full_disk_is_logged_once_until_a_save_succeeds(
    site: Site, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    source, _other = _pair(site)

    def _full() -> None:
        raise OSError("no space left")

    def logged() -> int:
        return sum("not saved" in r.getMessage() for r in caplog.records)

    with monkeypatch.context() as full:
        full.setattr(site.store, "_write", _full)
        site.window(source, True)
        for _ in range(10):
            site.run(1)
            site.report(source)
        assert logged() == 1
    site.run(1)
    assert site.stored()["r1"]["heads"] == ["r1h2"]
    with monkeypatch.context() as full:
        full.setattr(site.store, "_write", _full)
        site.window(source, False)
        site.run(5)
    assert logged() == 2


def test_unreadable_record_does_not_stop_the_store(site: Site) -> None:
    source, _other = _pair(site)
    site.window(source, True)
    data = json.loads(site.path.read_text(encoding="utf-8"))
    data["windows"] = {
        "r1": {"since": 12, "sources": None, "heads": ["0xR1H2", 3, ""], "shown": 1, "spent": {}},
        "ghost": {"heads": ["x"]},
        "r2": "bad",
    }
    site.path.write_text(json.dumps(data), encoding="utf-8")
    windows = RoomStore(site.path).load().windows()
    assert list(windows) == ["r1"]
    assert windows["r1"].heads == ("r1h2",)
    assert windows["r1"].since is None
    assert windows["r1"].shown == windows["r1"].spent == ()


def test_head_out_of_the_room_and_deleted_room_are_forgotten(site: Site) -> None:
    source, other = _pair(site)
    site.window(source, True)
    site.inject(
        "danfoss-rooms/bridge/request/room/set-members", {"room_id": "r1", "members": ["0xr1h1"]}
    )
    site.run(1)
    assert site.stored() == {}
    other.external = False
    site.report(other)
    site.inject(
        "danfoss-rooms/bridge/request/room/set-members",
        {"room_id": "r1", "members": ["0xr1h1", "0xr1h2"]},
    )
    site.run(1)
    assert "r1" in site.stored()
    site.inject("danfoss-rooms/bridge/request/room/delete", {"room_id": "r1"})
    assert site.stored() == {}
