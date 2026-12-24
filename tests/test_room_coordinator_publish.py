"""Publish-on-change and idempotent requests of the room coordinator (synthetic data only).

Incident of 21/12/2026: the coordinator republished its retained views on every Zigbee2MQTT state
or availability message (95 times a minute each), which starved Home Assistant's MQTT client. These
tests pin the fix: publish only what changed, at most once per tick, resend everything after a
broker reconnection, and never apply a repeated request twice.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from pydanfoss_cloud.bridge_daemon import _topic_matches
from pydanfoss_cloud.room_coordinator import (
    TRANSACTION_CACHE_MAX,
    TRANSACTION_CACHE_TTL_S,
    RoomCoordinator,
)
from pydanfoss_cloud.room_store import RoomStore

BASE = "danfoss-rooms"
ROOMS = f"{BASE}/bridge/rooms"
HOLIDAYS = f"{BASE}/bridge/holidays"
HEAT = f"{BASE}/bridge/heat_demand"
VIEWS = (ROOMS, HOLIDAYS, HEAT)
TZ = timezone(timedelta(hours=1))


class FakeTransport:
    """Records publishes, routes injected messages, and exposes a ``connected`` flag."""

    def __init__(self) -> None:
        self.published: list[tuple[str, str, bool]] = []
        self._subs: list[tuple[str, object]] = []
        self.connected = True

    def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
        self.published.append((topic, payload, retain))

    def subscribe(self, topic, callback) -> None:  # noqa: ANN001
        self._subs.append((topic, callback))

    def inject(self, topic: str, payload) -> None:  # noqa: ANN001
        text = payload if isinstance(payload, str) else json.dumps(payload)
        for sub, cb in self._subs:
            if _topic_matches(sub, topic):
                cb(topic, text)

    def count(self, topic: str) -> int:
        return sum(1 for t, _p, _r in self.published if t == topic)

    def all(self, topic: str) -> list[str]:
        return [p for t, p, _r in self.published if t == topic]

    def last(self, topic: str):
        found = self.all(topic)
        return found[-1] if found else None


class FakeClock:
    def __init__(self) -> None:
        self.mono = 1000.0
        self.wall = datetime(2026, 12, 21, 10, 0, tzinfo=TZ)

    def monotonic(self) -> float:
        return self.mono

    def wall_clock(self) -> datetime:
        return self.wall


def _desc(friendly: str, ieee: str) -> dict:
    return {
        "friendly_name": friendly,
        "ieee_address": ieee,
        "definition": {"vendor": "Danfoss", "model": "014G2461"},
    }


def _setup(tick_interval_s: float = 15.0):
    store = RoomStore()
    store.create("Salle test", "zigbee2mqtt", members=["0xA1", "0xB2"], room_id="r1")
    store.create("Autre salle", "zigbee2mqtt", members=["0xC3"], room_id="r2")
    tx = FakeTransport()
    clock = FakeClock()
    coord = RoomCoordinator(
        tx,
        store,
        tick_interval_s=tick_interval_s,
        relay_shadow=False,
        monotonic_fn=clock.monotonic,
        wall_clock_fn=clock.wall_clock,
    )
    # Drive ``tick`` by hand: never start the background tick thread in these tests.
    coord._tick_interval_s = 0.0  # noqa: SLF001 - start() must not spawn the thread
    coord.start()
    coord._tick_interval_s = tick_interval_s  # noqa: SLF001
    tx.inject(
        "zigbee2mqtt/bridge/devices",
        [_desc("head_a", "0xA1"), _desc("head_b", "0xB2"), _desc("head_c", "0xC3")],
    )
    return tx, coord, store, clock


def _counts(tx: FakeTransport) -> tuple[int, ...]:
    return tuple(tx.count(t) for t in VIEWS)


# --- publish on change ---------------------------------------------------------------------------


def test_start_publishes_every_view_once() -> None:
    tx, _coord, _store, _clock = _setup()
    assert tx.count(ROOMS) >= 1
    assert tx.count(HOLIDAYS) == 1
    assert tx.count(HEAT) >= 1


def test_no_republication_when_nothing_changed() -> None:
    tx, coord, _store, clock = _setup()
    tx.inject("zigbee2mqtt/head_a", {"local_temperature": 20.0, "pi_heating_demand": 0})
    coord.tick()
    baseline = _counts(tx)

    # The same state again, availability unchanged, and several ticks: nothing is resent.
    for _ in range(20):
        tx.inject("zigbee2mqtt/head_a", {"local_temperature": 20.0, "pi_heating_demand": 0})
        tx.inject("zigbee2mqtt/head_a/availability", "online")
    for _ in range(3):
        clock.mono += 15
        coord.tick()
    assert _counts(tx) == baseline


def test_state_messages_publish_at_most_once_per_tick() -> None:
    tx, coord, _store, clock = _setup()
    before = _counts(tx)

    # A burst of distinct state and availability messages between two ticks...
    for i in range(50):
        tx.inject("zigbee2mqtt/head_a", {"local_temperature": 18.0 + i / 10})
        tx.inject("zigbee2mqtt/head_c/availability", "offline" if i % 2 else "online")
    assert _counts(tx) == before, "nothing is published between two ticks"

    clock.mono += 15
    coord.tick()
    after = _counts(tx)
    assert after[0] == before[0] + 1, "exactly one bridge/rooms publication for the burst"
    assert after[1] == before[1], "holidays did not change"
    rooms = {r["group_id"]: r for r in json.loads(tx.last(ROOMS))}
    assert rooms["r1"]["temperature"] == 22.9, "the published view carries the latest state"


def test_heat_demand_compared_without_timestamp_but_kept_fresh() -> None:
    tx, coord, _store, clock = _setup()
    coord.tick()
    n = tx.count(HEAT)
    clock.mono += 15
    coord.tick()
    assert tx.count(HEAT) == n, "an unchanged heat demand is not resent every tick"

    # Resent before a consumer could see it expire (valid_for_s defaults to 900 s).
    clock.mono += 300
    coord.tick()
    assert tx.count(HEAT) == n + 1

    # A real change is published at the next tick.
    tx.inject("zigbee2mqtt/head_a", {"pi_heating_demand": 80, "local_temperature": 18.0})
    clock.mono += 15
    coord.tick()
    assert tx.count(HEAT) == n + 2
    assert json.loads(tx.last(HEAT))["calling"] is True


def test_heat_demand_ignores_the_tail_of_an_adaptation_run() -> None:
    tx, coord, _store, clock = _setup()
    run = {
        "adaptation_run_status": "in_progress",
        "heat_required": True,
        "running_state": "heat",
        "pi_heating_demand": 30,
        "local_temperature": 11.0,
        "occupied_heating_setpoint": 5,
        "programming_operation_mode": "setpoint",
        "radiator_covered": False,
    }

    def demand(message: dict, after_s: float) -> dict:
        clock.mono += after_s
        tx.inject("zigbee2mqtt/head_a", message)
        coord.tick()
        return json.loads(tx.last(HEAT))

    assert demand(run, 15)["calling"] is False
    for _ in range(2):  # the run is over, its demand not yet
        tail = demand({**run, "adaptation_run_status": "none"}, 60)
        assert tail["calling"] is False
        assert [r["heads"] for r in tail["rooms_discounted"]] == [1]
        # The device list is published again at any time: the run is not forgotten.
        listed = [_desc("head_a", "0xA1")]
        tx.inject("zigbee2mqtt/bridge/devices", listed)
    heating = {**run, "adaptation_run_status": "none", "occupied_heating_setpoint": 20}
    assert demand(heating, 15)["calling"] is True


def test_full_republication_after_broker_reconnect() -> None:
    tx, coord, _store, clock = _setup()
    coord.tick()
    baseline = _counts(tx)
    online_before = tx.all(f"{BASE}/bridge/state").count("online")

    tx.connected = False  # broker lost: the last will set bridge/state to offline
    clock.mono += 15
    coord.tick()
    assert _counts(tx) == baseline

    tx.connected = True
    clock.mono += 15
    coord.tick()
    assert _counts(tx) == tuple(c + 1 for c in baseline), "each view resent once, unchanged"
    assert tx.all(f"{BASE}/bridge/state").count("online") == online_before + 1

    clock.mono += 15
    coord.tick()
    assert _counts(tx) == tuple(c + 1 for c in baseline), "and only once"


def test_short_outage_between_two_ticks_is_caught_by_connect_generation() -> None:
    """An outage shorter than a tick: ``connected`` is never seen False, the counter moves."""
    tx, coord, _store, clock = _setup()
    tx.connect_generation = 1
    coord._connect_generation = 1  # noqa: SLF001 - as recorded by start()
    coord.tick()
    baseline = _counts(tx)
    online_before = tx.all(f"{BASE}/bridge/state").count("online")

    tx.connect_generation = 2  # disconnected and reconnected between two ticks
    clock.mono += 15
    coord.tick()
    assert _counts(tx) == tuple(c + 1 for c in baseline)
    assert tx.all(f"{BASE}/bridge/state").count("online") == online_before + 1

    clock.mono += 15
    coord.tick()
    assert _counts(tx) == tuple(c + 1 for c in baseline), "only once per reconnection"


def test_reconnect_counting_transport_counts_successful_connections() -> None:
    from pydanfoss_cloud.room_coordinator import _ReconnectCountingTransport

    class _Client:
        def subscribe(self, *_a, **_k) -> None:  # noqa: ANN002, ANN003
            pass

    transport = _ReconnectCountingTransport("broker.invalid")
    transport._on_connect(_Client(), None, None, 5)  # noqa: SLF001 - refused
    assert transport.connect_generation == 0
    transport._on_connect(_Client(), None, None, 0)  # noqa: SLF001
    transport._on_connect(_Client(), None, None, 0)  # noqa: SLF001
    assert transport.connect_generation == 2
    assert transport.connected is True


def test_publication_while_disconnected_is_retried() -> None:
    tx, coord, _store, clock = _setup()
    coord.tick()
    tx.connected = False
    tx.inject("zigbee2mqtt/head_a", {"local_temperature": 23.5})
    clock.mono += 15
    coord.tick()
    n = tx.count(ROOMS)
    clock.mono += 15
    coord.tick()
    assert tx.count(ROOMS) == n + 1, "not remembered while disconnected, so sent again"


def test_refresh_and_requests_publish_at_once() -> None:
    tx, coord, _store, _clock = _setup()
    n = tx.count(ROOMS)
    tx.inject(f"{BASE}/bridge/request/refresh", {"transaction": "t-refresh"})
    assert tx.count(ROOMS) == n + 1
    assert json.loads(tx.last(f"{BASE}/bridge/response/refresh"))["refreshed"] is True
    tx.inject(f"{BASE}/bridge/request/room/rename", {"room_id": "r2", "name": "Renommée"})
    assert tx.count(ROOMS) == n + 2
    assert json.loads(tx.last(f"{BASE}/bridge/response/room/rename"))["status"] == "ok"


# --- idempotent requests -------------------------------------------------------------------------


def test_repeated_transaction_is_not_applied_twice() -> None:
    tx, _coord, store, _clock = _setup()
    req = {"name": "Nouvelle salle", "members": ["0xD4"], "transaction": "tx-0001"}
    tx.inject(f"{BASE}/bridge/request/room/create", req)
    tx.inject(f"{BASE}/bridge/request/room/create", req)  # QoS 1 redelivery

    assert len(store.rooms()) == 3, "one room created, not two"
    replies = tx.all(f"{BASE}/bridge/response/room/create")
    assert len(replies) == 2, "the repeated request is answered"
    assert replies[0] == replies[1], "with the response already sent"
    assert json.loads(replies[0])["transaction"] == "tx-0001"


def test_repeated_transaction_holiday_set() -> None:
    tx, _coord, store, _clock = _setup()
    req = {
        "name": "Noël",
        "start": "2026-12-21T18:00:00+01:00",
        "end": "2027-01-03T18:00:00+01:00",
        "temperature": 12.0,
        "room_ids": ["r1"],
        "transaction": 42,
    }
    tx.inject(f"{BASE}/bridge/request/holiday/set", req)
    tx.inject(f"{BASE}/bridge/request/holiday/set", req)
    assert len(store.holidays()) == 1
    replies = tx.all(f"{BASE}/bridge/response/holiday/set")
    assert replies[0] == replies[1]


def test_same_transaction_with_other_payload_is_a_new_request() -> None:
    tx, _coord, store, _clock = _setup()
    tx.inject(f"{BASE}/bridge/request/room/create", {"name": "Une", "transaction": "t"})
    tx.inject(f"{BASE}/bridge/request/room/create", {"name": "Deux", "transaction": "t"})
    assert {"Une", "Deux"} <= {r.name for r in store.rooms()}


def test_transaction_window_is_bounded_by_age_and_size() -> None:
    tx, coord, _store, clock = _setup()
    req = {"transaction": "old"}
    tx.inject(f"{BASE}/bridge/request/refresh", req)
    n = tx.count(ROOMS)
    clock.mono += TRANSACTION_CACHE_TTL_S + 1
    tx.inject(f"{BASE}/bridge/request/refresh", req)
    assert tx.count(ROOMS) == n + 1, "after the window, the request is handled again"

    for i in range(TRANSACTION_CACHE_MAX + 10):
        tx.inject(f"{BASE}/bridge/request/refresh", {"transaction": f"t{i}"})
    assert len(coord._txn) <= TRANSACTION_CACHE_MAX  # noqa: SLF001


def test_identical_holiday_without_transaction_returns_existing_id() -> None:
    tx, _coord, store, _clock = _setup()
    req = {
        "name": "Vacances test",
        "start": "2026-12-21T18:00:00+01:00",
        "end": "2027-01-03T18:00:00+01:00",
        "temperature": 12.0,
        "room_ids": ["r1", "r2"],
    }
    tx.inject(f"{BASE}/bridge/request/holiday/set", req)
    first = json.loads(tx.last(f"{BASE}/bridge/response/holiday/set"))
    # Same holiday again, rooms in another order: refused as a duplicate, existing id returned.
    tx.inject(f"{BASE}/bridge/request/holiday/set", {**req, "room_ids": ["r2", "r1"]})
    second = json.loads(tx.last(f"{BASE}/bridge/response/holiday/set"))

    assert second["status"] == "ok"
    assert second["duplicate"] is True
    assert second["holiday"]["holiday_id"] == first["holiday"]["holiday_id"]
    assert len(store.holidays()) == 1

    # A different temperature is a different holiday.
    tx.inject(f"{BASE}/bridge/request/holiday/set", {**req, "temperature": 14.0})
    assert len(store.holidays()) == 2
