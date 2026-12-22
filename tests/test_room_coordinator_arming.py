"""Runtime arming of the room coordinator: ``room/arm`` / ``room/disarm`` (synthetic data only).

21/12/2026: arming 14 rooms one by one through the add-on option ``armed_rooms`` restarted the
add-on each time, and every restart flooded the broker. These tests pin the runtime path: closed by
default, persisted in the store, option rooms never disarmed by a request, batches all or nothing,
a disarmed room gets no further ``/set``, and ``bridge/rooms`` shows ``armed`` / ``armed_source``.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from pydanfoss_cloud.bridge_daemon import _topic_matches
from pydanfoss_cloud.room_coordinator import (
    RoomCoordinator,
    build_arg_parser,
    load_coordinator_config,
)
from pydanfoss_cloud.room_store import RoomStore

BASE = "danfoss-rooms"
ROOMS = f"{BASE}/bridge/rooms"
TZ = timezone(timedelta(hours=1))


class FakeTransport:
    def __init__(self) -> None:
        self.published: list[tuple[str, str, bool]] = []
        self._subs: list[tuple[str, Any]] = []

    def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
        self.published.append((topic, payload, retain))

    def subscribe(self, topic: str, callback: Any) -> None:
        self._subs.append((topic, callback))

    def inject(self, topic: str, payload: Any) -> None:
        text = payload if isinstance(payload, str) else json.dumps(payload)
        for sub, cb in self._subs:
            if _topic_matches(sub, topic):
                cb(topic, text)

    def all(self, topic: str) -> list[str]:
        return [p for t, p, _r in self.published if t == topic]

    def count(self, topic: str) -> int:
        return len(self.all(topic))

    def response(self, action: str) -> dict[str, Any]:
        found = self.all(f"{BASE}/bridge/response/{action}")
        assert found, f"no response to {action}"
        return json.loads(found[-1])

    def sets(self) -> list[tuple[str, dict[str, Any]]]:
        return [
            (t, json.loads(p))
            for t, p, _r in self.published
            if t.startswith("zigbee2mqtt/") and t.endswith("/set")
        ]


class FakeClock:
    def __init__(self, wall: datetime | None = None) -> None:
        self.mono = 1000.0
        self.wall = wall or datetime(2026, 12, 21, 10, 0, tzinfo=TZ)

    def monotonic(self) -> float:
        return self.mono

    def wall_clock(self) -> datetime:
        return self.wall


def _desc(friendly: str, ieee: str) -> dict[str, Any]:
    return {
        "friendly_name": friendly,
        "ieee_address": ieee,
        "definition": {"vendor": "Danfoss", "model": "014G2461"},
    }


def _store(path: Path | None = None) -> RoomStore:
    store = RoomStore(path)
    store.create("Salle A", "zigbee2mqtt", members=["0xA1", "0xA2"], room_id="r1")
    store.create("Salle B", "zigbee2mqtt", members=["0xB1", "0xB2"], room_id="r2")
    store.create("Salle C", "zigbee2mqtt", members=["0xC1", "0xC2"], room_id="r3")
    return store


def _start(
    store: RoomStore,
    *,
    allow: bool = True,
    armed: tuple[str, ...] = (),
    clock: FakeClock | None = None,
    **kw: Any,
) -> tuple[FakeTransport, RoomCoordinator]:
    tx = FakeTransport()
    clock = clock or FakeClock()
    coord = RoomCoordinator(
        tx,
        store,
        armed_rooms=armed,
        allow_runtime_arming=allow,
        propagate_window_open=True,
        tick_interval_s=0.0,
        relay_shadow=False,
        monotonic_fn=clock.monotonic,
        wall_clock_fn=clock.wall_clock,
        **kw,
    )
    coord.start()
    tx.inject(
        "zigbee2mqtt/bridge/devices",
        [_desc(f"head_{rid}{n}", f"0x{rid}{n}") for rid in ("A", "B", "C") for n in (1, 2)],
    )
    return tx, coord


def _request(tx: FakeTransport, action: str, payload: dict[str, Any]) -> dict[str, Any]:
    tx.inject(f"{BASE}/bridge/request/{action}", payload)
    return tx.response(action)


def _views(tx: FakeTransport) -> dict[str, dict[str, Any]]:
    return {v["group_id"]: v for v in json.loads(tx.all(ROOMS)[-1])}


def _window_open(tx: FakeTransport, head: str) -> None:
    """A head reports an open window: an armed room propagates it to the other head (a /set)."""
    tx.inject(f"zigbee2mqtt/{head}", {"window_open_internal": "open"})


# --- closed by default -------------------------------------------------------------------------


def test_requests_refused_when_runtime_arming_is_off() -> None:
    store = _store()
    tx, _coord = _start(store, allow=False)
    for action in ("room/arm", "room/disarm"):
        reply = _request(tx, action, {"room_id": "r1", "transaction": f"t-{action}"})
        assert reply["status"] == "closed"
        assert "allow_runtime_arming" in reply["error"]
        assert reply["transaction"] == f"t-{action}"
    assert store.armed_rooms() == frozenset()
    _window_open(tx, "head_A1")
    assert tx.sets() == []
    assert _views(tx)["r1"]["armed"] is False


def test_config_flag_closed_by_default(tmp_path: Path) -> None:
    args = build_arg_parser().parse_args([])
    assert load_coordinator_config(args).allow_runtime_arming is False
    opts = tmp_path / "options.json"
    opts.write_text(json.dumps({"allow_runtime_arming": True}), encoding="utf-8")
    assert load_coordinator_config(args, options_path=opts).allow_runtime_arming is True
    cli = build_arg_parser().parse_args(["--allow-runtime-arming"])
    assert load_coordinator_config(cli).allow_runtime_arming is True


# --- arm / disarm ------------------------------------------------------------------------------


def test_arm_one_room_takes_effect_without_restart() -> None:
    store = _store()
    tx, _coord = _start(store)
    _window_open(tx, "head_A1")
    assert tx.sets() == []  # not armed yet

    reply = _request(tx, "room/arm", {"room_id": "r1", "transaction": 1})
    assert reply["status"] == "ok"
    assert reply["armed"] == ["r1"]
    assert reply["armed_rooms"] == ["r1"]
    view = _views(tx)["r1"]
    assert view["armed"] is True
    assert view["armed_source"] == "runtime"
    assert _views(tx)["r2"]["armed"] is False
    assert _views(tx)["r2"]["armed_source"] is None

    tx.inject("zigbee2mqtt/head_A1", {"window_open_internal": "closed"})
    _window_open(tx, "head_A1")
    assert ("zigbee2mqtt/head_A2/set", {"window_open_external": True}) in tx.sets()


def test_arm_and_disarm_a_batch_in_one_request() -> None:
    store = _store()
    tx, _coord = _start(store)
    reply = _request(tx, "room/arm", {"room_ids": ["r1", "r2"], "transaction": "lot-1"})
    assert reply["status"] == "ok"
    assert reply["armed"] == ["r1", "r2"]
    assert store.armed_rooms() == {"r1", "r2"}

    reply = _request(tx, "room/disarm", {"room_ids": ["r1", "r2"], "transaction": "lot-2"})
    assert reply["status"] == "ok"
    assert reply["disarmed"] == ["r1", "r2"]
    assert store.armed_rooms() == frozenset()
    assert not any(v["armed"] for v in _views(tx).values())


def test_arm_unknown_room_refuses_the_whole_batch() -> None:
    store = _store()
    tx, _coord = _start(store)
    reply = _request(tx, "room/arm", {"room_ids": ["r1", "nope"]})
    assert reply["status"] == "error"
    assert "nope" in reply["error"]
    assert store.armed_rooms() == frozenset()
    assert _request(tx, "room/arm", {"room_ids": []})["status"] == "error"
    assert _request(tx, "room/arm", {})["status"] == "error"


def test_disarm_of_an_option_room_is_refused() -> None:
    store = _store()
    tx, _coord = _start(store, armed=("r1",))
    assert _views(tx)["r1"]["armed_source"] == "option"
    _request(tx, "room/arm", {"room_id": "r2"})

    reply = _request(tx, "room/disarm", {"room_ids": ["r2", "r1"]})
    assert reply["status"] == "error"
    assert "armed_rooms" in reply["error"]
    assert store.armed_rooms() == {"r2"}  # nothing disarmed

    # Arming an option room is a harmless no-op that does not persist a second arming.
    reply = _request(tx, "room/arm", {"room_id": "r1"})
    assert reply["status"] == "ok"
    assert reply["armed"] == []
    assert reply["unchanged"] == ["r1"]
    assert store.armed_rooms() == {"r2"}
    assert _views(tx)["r1"]["armed_source"] == "option"


def test_disarm_unknown_or_not_armed_room() -> None:
    store = _store()
    tx, _coord = _start(store)
    assert _request(tx, "room/disarm", {"room_id": "nope"})["status"] == "error"
    reply = _request(tx, "room/disarm", {"room_id": "r3"})
    assert reply["status"] == "ok"
    assert reply["disarmed"] == []
    assert reply["unchanged"] == ["r3"]


def test_delete_drops_the_runtime_arming() -> None:
    store = _store()
    tx, _coord = _start(store)
    _request(tx, "room/arm", {"room_ids": ["r1", "r2"]})
    assert _request(tx, "room/delete", {"room_id": "r1"})["status"] == "ok"
    assert store.armed_rooms() == {"r2"}


# --- persistence -------------------------------------------------------------------------------


def test_runtime_arming_survives_a_restart(tmp_path: Path) -> None:
    path = tmp_path / "rooms.json"
    store = _store(path)
    tx, coord = _start(store)
    _request(tx, "room/arm", {"room_ids": ["r1", "r3"]})
    coord.stop()

    reloaded = RoomStore(path).load()
    assert reloaded.armed_rooms() == {"r1", "r3"}
    tx2, _coord2 = _start(reloaded)
    views = _views(tx2)
    assert views["r1"]["armed_source"] == "runtime"
    assert views["r3"]["armed"] is True
    _window_open(tx2, "head_C1")
    assert ("zigbee2mqtt/head_C2/set", {"window_open_external": True}) in tx2.sets()


def test_persisted_arming_ignored_when_the_option_is_turned_off(tmp_path: Path) -> None:
    path = tmp_path / "rooms.json"
    store = _store(path)
    store.arm(["r1"])
    tx, _coord = _start(RoomStore(path).load(), allow=False)
    assert _views(tx)["r1"]["armed"] is False
    _window_open(tx, "head_A1")
    assert tx.sets() == []


def test_store_drops_an_arming_whose_room_is_gone(tmp_path: Path) -> None:
    path = tmp_path / "rooms.json"
    store = _store(path)
    store.arm(["r1"])
    data = json.loads(path.read_text(encoding="utf-8"))
    data["armed_rooms"].append("ghost")
    path.write_text(json.dumps(data), encoding="utf-8")
    assert RoomStore(path).load().armed_rooms() == {"r1"}


# --- idempotence & publication -----------------------------------------------------------------


def test_replayed_transaction_is_not_applied_again() -> None:
    store = _store()
    tx, _coord = _start(store)
    _request(tx, "room/arm", {"room_id": "r1", "transaction": "t1"})
    _request(tx, "room/disarm", {"room_id": "r1", "transaction": "t2"})
    assert store.armed_rooms() == frozenset()
    responses = tx.count(f"{BASE}/bridge/response/room/arm")

    # QoS 1 redelivery of the first arm: answered from the cache, the room stays disarmed.
    tx.inject(f"{BASE}/bridge/request/room/arm", {"room_id": "r1", "transaction": "t1"})
    assert store.armed_rooms() == frozenset()
    assert tx.count(f"{BASE}/bridge/response/room/arm") == responses + 1
    assert tx.response("room/arm")["armed"] == ["r1"]


def test_bridge_rooms_republished_on_change_only() -> None:
    store = _store()
    tx, _coord = _start(store)
    before = tx.count(ROOMS)
    _request(tx, "room/arm", {"room_id": "r1"})
    assert tx.count(ROOMS) == before + 1
    _request(tx, "room/arm", {"room_id": "r1"})  # already armed: same view, nothing sent
    assert tx.count(ROOMS) == before + 1
    _request(tx, "room/disarm", {"room_id": "r1"})
    assert tx.count(ROOMS) == before + 2


# --- disarm: no more writes --------------------------------------------------------------------


def test_disarmed_room_gets_no_set_and_no_clean_up_write() -> None:
    store = _store()
    tx, coord = _start(store)
    _request(tx, "room/arm", {"room_id": "r1"})
    _window_open(tx, "head_A1")
    assert tx.sets() == [("zigbee2mqtt/head_A2/set", {"window_open_external": True})]
    tx.published.clear()

    _request(tx, "room/disarm", {"room_id": "r1"})
    assert tx.sets() == []  # no clean-up write (window_open_external stays as it was)
    tx.inject("zigbee2mqtt/head_A1", {"window_open_internal": "closed"})
    _window_open(tx, "head_A1")
    coord.tick()
    assert tx.sets() == []

    # A write already queued (a job running when the room was disarmed) is dropped at publish.
    dev = coord._fleet["a2"]  # noqa: SLF001
    coord._publish_payload(dev, {"occupied_heating_setpoint": 19.0})  # noqa: SLF001
    assert tx.sets() == []


# --- holidays ----------------------------------------------------------------------------------


def test_room_armed_during_an_active_holiday_joins_it() -> None:
    start = datetime(2026, 12, 21, 8, 0, tzinfo=TZ)
    store = _store()
    clock = FakeClock(wall=start + timedelta(hours=2))
    tx, coord = _start(store, armed=("r1",), enable_holidays=True, clock=clock)
    _request(
        tx,
        "holiday/set",
        {
            "holiday_id": "h1",
            "start": "2026-12-21T08:00:00+01:00",
            "end": "2026-12-24T18:00:00+01:00",
            "temperature": 12.0,
            "room_ids": ["r1", "r2"],
        },
    )
    hol = store.get_holiday("h1")
    assert hol.active is True
    assert set(hol.saved_modes) == {"r1"}
    tx.published.clear()

    _request(tx, "room/arm", {"room_id": "r2"})
    coord.tick(wall_now=clock.wall)
    holiday_set = {
        "occupied_heating_setpoint_scheduled": 12.0,
        "programming_operation_mode": "setpoint",
    }
    assert sorted(t for t, b in tx.sets() if b == holiday_set) == [
        "zigbee2mqtt/head_B1/set",
        "zigbee2mqtt/head_B2/set",
    ]
    assert set(store.get_holiday("h1").saved_modes) == {"r1", "r2"}
    assert store.get("r2").desired["mode"] == "holiday"

    # Next pass: nothing applied twice.
    tx.published.clear()
    coord.tick(wall_now=clock.wall)
    assert tx.sets() == []

    # End edge: both rooms that entered the holiday leave it.
    clock.wall = datetime(2026, 12, 25, 10, 0, tzinfo=TZ)
    coord.tick(wall_now=clock.wall)
    back = {t for t, b in tx.sets() if b == {"programming_operation_mode": "schedule"}}
    assert back == {f"zigbee2mqtt/head_{r}{n}/set" for r in ("A", "B") for n in (1, 2)}
    assert store.get_holiday("h1").active is False


# --- relecture : vacances en cours, visibilité au déploiement, tâche interrompue -----------------


def _holiday_setup(clock: FakeClock, **kw: Any) -> tuple[FakeTransport, RoomCoordinator, RoomStore]:
    store = _store()
    tx, coord = _start(store, armed=("r1",), enable_holidays=True, clock=clock, **kw)
    _request(
        tx,
        "holiday/set",
        {
            "holiday_id": "h1",
            "start": "2026-12-21T08:00:00+01:00",
            "end": "2026-12-24T18:00:00+01:00",
            "temperature": 5.0,
            "room_ids": ["r1", "r2"],
        },
    )
    return tx, coord, store


def test_disarm_refused_while_the_room_is_on_holiday() -> None:
    clock = FakeClock()
    tx, coord, store = _holiday_setup(clock)
    _request(tx, "room/arm", {"room_ids": ["r2", "r3"]})
    coord.tick(wall_now=clock.wall)
    assert set(store.get_holiday("h1").saved_modes) == {"r1", "r2"}

    reply = _request(tx, "room/disarm", {"room_ids": ["r3", "r2"]})
    assert reply["status"] == "error"
    assert "h1" in reply["error"]
    assert "holiday/cancel" in reply["error"]
    assert store.armed_rooms() == {"r2", "r3"}  # all or nothing: r3 stays armed too

    assert _request(tx, "holiday/cancel", {"holiday_id": "h1"})["status"] == "ok"
    assert _request(tx, "room/disarm", {"room_ids": ["r3", "r2"]})["status"] == "ok"
    assert store.armed_rooms() == frozenset()


def test_holidays_view_lists_the_rooms_applied() -> None:
    clock = FakeClock()
    tx, coord, _store = _holiday_setup(clock)
    view = json.loads(tx.all(f"{BASE}/bridge/holidays")[-1])["h1"]
    assert view["detail"]["rooms"] == ["r1", "r2"]
    assert view["applied_rooms"] == ["r1"]  # r2 is not armed: not on holiday

    reply = _request(tx, "room/arm", {"room_ids": ["r2", "r3"]})
    assert reply["joins_active_holidays"] == {"r2": ["h1"]}
    coord.tick(wall_now=clock.wall)
    view = json.loads(tx.all(f"{BASE}/bridge/holidays")[-1])["h1"]
    assert view["applied_rooms"] == ["r1", "r2"]
    # Already applied: arming again announces nothing.
    assert _request(tx, "room/arm", {"room_id": "r2"})["joins_active_holidays"] == {}


def test_arm_reply_announces_no_holiday_when_holidays_are_off() -> None:
    store = _store()
    store.upsert_holiday(
        holiday_id="h1",
        start="2026-12-21T08:00:00+01:00",
        end="2026-12-24T18:00:00+01:00",
        temperature=5.0,
        room_ids=["r1"],
    )
    tx, _coord = _start(store)
    assert _request(tx, "room/arm", {"room_id": "r1"})["joins_active_holidays"] == {}


def test_start_logs_the_rooms_joining_a_running_holiday(tmp_path: Path, caplog: Any) -> None:
    path = tmp_path / "rooms.json"
    store = _store(path)
    store.upsert_holiday(
        holiday_id="h1",
        start="2026-12-21T08:00:00+01:00",
        end="2026-12-24T18:00:00+01:00",
        temperature=5.0,
        room_ids=["r1", "r2"],
        active=True,
        saved_modes={"r1": "schedule"},
    )
    store.arm(["r2"])
    caplog.set_level("INFO", logger="pydanfoss_cloud.room_coordinator")
    _start(RoomStore(path).load(), armed=("r1",), enable_holidays=True)
    joined = [r.getMessage() for r in caplog.records if "join a running holiday" in r.getMessage()]
    assert joined
    assert "'r2': ['h1']" in joined[0]
    assert "r1" not in joined[0].split(":", 2)[-1]


def test_disarm_during_a_running_job_ends_it_with_a_clear_status() -> None:
    store = _store()
    tx, coord = _start(store, setpoint_timeout_s=10.0, setpoint_retries=0)
    for head in ("head_A1", "head_A2"):
        tx.inject(
            f"zigbee2mqtt/{head}",
            {"min_heat_setpoint_limit": 5.0, "max_heat_setpoint_limit": 35.0},
        )
    _request(tx, "room/arm", {"room_id": "r1"})
    tx.inject(f"{BASE}/bridge/request/room/set-setpoint", {"room_id": "r1", "setpoint": 20.0})
    _request(tx, "room/disarm", {"room_id": "r1"})
    for thread in list(coord._jobs):  # noqa: SLF001
        thread.join(timeout=5.0)
        assert not thread.is_alive()  # well before the 10 s confirmation timeout
    reply = tx.response("room/set-setpoint")
    assert reply["job_status"] != "applied"
    assert any("disarmed" in (h.get("detail") or "") for h in reply["heads"])
