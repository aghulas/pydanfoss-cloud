"""The bridge when its reads go wrong or come late: cloud outage, partial list, dead link, lag."""

from __future__ import annotations

import asyncio
import json
import time
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest

from pydanfoss_cloud import bridge_daemon
from pydanfoss_cloud.bridge_daemon import (
    LINK_REFUSED_RETRY_S,
    LINK_RETRY_MAX_S,
    LINK_RETRY_S,
    BridgeConfig,
    CloudLinkKeeper,
    PahoMqttTransport,
    StandaloneDanfoss2MqttDaemon,
    async_run_bridge,
    read_back_setpoint,
)
from pydanfoss_cloud.bridge_health import (
    EMPTY_HOME_READS,
    STALE_AFTER_S,
    FleetMemory,
    ReadHealth,
    stale_after,
)
from pydanfoss_cloud.client import CloudAuthError, CloudError
from pydanfoss_cloud.cloud_dp199 import PUSHED_DP_TTL_S, HeadOverlay, decode_pushed_dps
from pydanfoss_cloud.decode import DanfossDevice, decode_device
from pydanfoss_cloud.mqtt_client import STATE_CONNECTED, STATE_REFUSED
from pydanfoss_cloud.rooms import Room, aggregate_room

BASE = "danfoss2mqtt"


class _Clock:
    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.now = 1000.0
        monkeypatch.setattr(bridge_daemon.time, "monotonic", lambda: self.now)


class _Tx:
    def __init__(self) -> None:
        self.sent: list[tuple[str, str]] = []
        self.subs: dict[str, Any] = {}

    def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
        self.sent.append((topic, payload))

    def subscribe(self, topic: str, callback: Any) -> None:
        self.subs[topic] = callback

    def all(self, suffix: str) -> list[str]:
        return [p for t, p in self.sent if t == f"{BASE}/{suffix}"]

    def last(self, suffix: str) -> Any:
        payload = self.all(suffix)[-1]
        return json.loads(payload) if payload[:1] in "[{" else payload


def _head(i: int, **dps: Any) -> DanfossDevice:
    base = {"2": "at_home", "3": "NoHeat", "24": 200, "118": 200, "119": 170, "171": 2000}
    return decode_device(
        {
            "devId": f"head{i}",
            "name": f"H{i}",
            "category": "wk",
            "productId": "03wvrwpv",
            "nodeId": f"node{i}",
            "meshId": "gw1",
            "isOnline": True,
            "dps": {**base, **dps},
        }
    )


def _room(*members: str) -> Room:
    return Room("grp1", "Room", "pid", "home1", members)


def _daemon(tx: _Tx, *heads: DanfossDevice) -> StandaloneDanfoss2MqttDaemon:
    daemon = StandaloneDanfoss2MqttDaemon(tx)
    daemon.stale_after_s = STALE_AFTER_S
    room = aggregate_room(_room(*(h.id for h in heads)), list(heads))
    daemon.publish_fleet(list(heads), rooms=[room])
    return daemon


# --- 1. cloud outage ---------------------------------------------------------------------------


def test_stale_after_follows_a_slow_poll() -> None:
    assert stale_after(60) == STALE_AFTER_S
    assert stale_after(900) == 2700


def test_unread_devices_go_offline_and_come_back(monkeypatch: pytest.MonkeyPatch) -> None:
    clock, tx = _Clock(monkeypatch), _Tx()
    daemon = _daemon(tx, _head(1), _head(2))
    clock.now += STALE_AFTER_S
    daemon.refresh_freshness()
    assert tx.all("H1/availability") == ["online"]  # not older than the limit
    clock.now += 1
    daemon.refresh_freshness()
    assert tx.last("H1/availability") == tx.last("H2/availability") == "offline"
    assert tx.last("bridge/rooms")[0]["online"] is False
    count = len(tx.sent)
    daemon.refresh_freshness()
    assert len(tx.sent) == count  # said once
    daemon.publish_fleet([_head(1), _head(2)])
    assert tx.last("H1/availability") == "online"
    assert tx.last("bridge/rooms")[0]["online"] is True


def test_a_head_still_heard_stays_online(monkeypatch: pytest.MonkeyPatch) -> None:
    clock, tx = _Clock(monkeypatch), _Tx()
    daemon = _daemon(tx, _head(1), _head(2))
    clock.now += STALE_AFTER_S - 10
    daemon.apply_cloud_push("node1", {"3": "Heat"})
    clock.now += 20
    daemon.refresh_freshness()
    assert tx.last("H1/availability") == "online"
    assert tx.last("H2/availability") == "offline"
    # A head already offline comes back with its own report.
    daemon.apply_cloud_push("node2", {"3": "Heat"})
    assert tx.last("H2/availability") == "online"


def test_without_a_limit_nothing_goes_offline(monkeypatch: pytest.MonkeyPatch) -> None:
    clock, tx = _Clock(monkeypatch), _Tx()
    daemon = _daemon(tx, _head(1))
    daemon.stale_after_s = None
    clock.now += 10 * STALE_AFTER_S
    daemon.refresh_freshness()
    assert tx.last("H1/availability") == "online"


def test_read_health_states() -> None:
    health = ReadHealth(stale_after_s=100, started=0)
    assert health.state(50) == "starting"
    assert health.state(101) == "stale"  # never read
    health.succeeded(now=200, at=1.7e9)
    assert health.state(250) == "ok"
    health.failed()
    assert health.state(250) == "degraded"
    assert health.state(301) == "stale"
    health.succeeded(now=310, at=1.7e9, kept=2)
    doc = health.payload(311, {"state": "off", "last_message": None})
    assert doc["read"] == {
        "state": "degraded",
        "last_success": 1700000000,
        "failures": 0,
        "devices_kept": 2,
        "stale_after_s": 100,
    }


def test_last_state_is_sent_again_after_a_reconnection() -> None:
    published: list[tuple[str, str]] = []
    client = SimpleNamespace(
        publish=lambda t, p, **_k: published.append((t, p)), subscribe=lambda *_a, **_k: None
    )
    transport = PahoMqttTransport("broker")
    transport._client = client
    transport._on_connect(client, None, None, 0)
    assert published == []  # nothing said yet
    transport.publish(f"{BASE}/bridge/state", "online", retain=True)
    transport.publish(f"{BASE}/H1", "{}", retain=True)
    transport._on_disconnect(client, None, 7)  # the broker publishes the last will
    published.clear()
    transport._on_connect(client, None, None, 0)
    assert published == [(f"{BASE}/bridge/state", "online")]


def test_room_temperature_follows_during_an_outage(monkeypatch: pytest.MonkeyPatch) -> None:
    clock, tx = _Clock(monkeypatch), _Tx()
    daemon = _daemon(tx, _head(1), _head(2, **{"24": 100}))
    assert tx.last("bridge/rooms")[0]["temperature"] == 15.0
    clock.now += STALE_AFTER_S - 10
    daemon.apply_cloud_push("node1", {"3": "Heat"})
    clock.now += 20
    daemon.refresh_freshness()  # head 2 is out: only head 1 counts
    assert tx.last("bridge/rooms")[0]["temperature"] == 20.0


# --- 3. incomplete list ------------------------------------------------------------------------


def _merge(memory: FleetMemory, ids: dict[int, str], complete: bool = True) -> set[str]:
    devices = [_head(i) for i in ids]
    homes = {f"head{i}": gid for i, gid in ids.items()}
    fleet, merged, kept = memory.merge(devices, complete=complete, device_home=homes)
    assert {d.id for d in fleet} == {d.id for d in devices} | kept
    assert set(merged) == {d.id for d in fleet}
    return set(kept)


def test_a_silent_home_keeps_its_devices_and_a_removed_device_goes() -> None:
    memory = FleetMemory()
    assert _merge(memory, {1: "a", 2: "a", 3: "b"}) == set()
    for _ in range(EMPTY_HOME_READS + 2):  # home b gives no list: kept as long as it lasts
        assert _merge(memory, {1: "a", 2: "a"}, complete=False) == {"head3"}
    # Even then, home a answered without head2: that one was removed.
    assert _merge(memory, {1: "a"}, complete=False) == {"head3"}
    assert _merge(memory, {1: "a", 3: "b"}) == set()


def test_an_empty_home_is_believed_after_a_few_reads() -> None:
    memory = FleetMemory()
    _merge(memory, {1: "a", 3: "b"})
    for _ in range(EMPTY_HOME_READS - 1):
        assert _merge(memory, {1: "a"}) == {"head3"}
    assert _merge(memory, {1: "a"}) == set()


def test_an_answer_resets_the_count_of_empty_reads() -> None:
    memory = FleetMemory()
    _merge(memory, {1: "a", 3: "b"})
    for _ in range(3):
        assert _merge(memory, {1: "a"}) == {"head3"}
        assert _merge(memory, {1: "a", 3: "b"}) == set()


def test_kept_devices_keep_their_room_links_and_age(monkeypatch: pytest.MonkeyPatch) -> None:
    clock, tx = _Clock(monkeypatch), _Tx()
    daemon = StandaloneDanfoss2MqttDaemon(tx)
    daemon.stale_after_s = STALE_AFTER_S
    heads = [_head(1), _head(2)]
    rooms = [aggregate_room(_room("head2"), [heads[1]])]
    daemon.publish_fleet(heads, rooms=rooms, device_rooms={"head1": "r1", "head2": "r2"})
    clock.now += STALE_AFTER_S + 1
    daemon.publish_fleet(heads, rooms=[], device_rooms={"head1": "r1"}, kept=frozenset({"head2"}))
    assert [r["group_id"] for r in tx.last("bridge/rooms")] == ["grp1"]
    entry = next(e for e in tx.last("bridge/devices") if e["friendly_name"] == "H2")
    assert entry["danfoss"]["room_id"] == "r2"
    assert tx.last("H1/availability") == "online"
    assert tx.last("H2/availability") == "offline"


def test_a_kept_device_does_not_expire_its_pushes(monkeypatch: pytest.MonkeyPatch) -> None:
    clock, tx = _Clock(monkeypatch), _Tx()
    daemon = _daemon(tx, _head(1))
    daemon.apply_cloud_push("node1", {"3": "Heat"})
    clock.now += PUSHED_DP_TTL_S + 1
    daemon.publish_fleet([_head(1)], kept=frozenset({"head1"}))
    assert tx.last("H1")["running_state"] == "heat"
    daemon.publish_fleet([_head(1)])
    assert tx.last("H1")["running_state"] == "idle"


# --- run loop ----------------------------------------------------------------------------------


async def _run(client: Any, tx: _Tx, steps: int, **config: Any) -> list[int]:
    """Run the bridge for ``steps`` polls (the first, then refreshes); messages sent after each."""
    stop = asyncio.Event()
    cfg = BridgeConfig(poll_interval=600, firmware_interval=0, **config)
    task = asyncio.create_task(async_run_bridge(cfg, transport=tx, client=client, stop_event=stop))
    marks = []
    for step in range(steps):
        if step:
            tx.subs[f"{BASE}/bridge/request/+"](f"{BASE}/bridge/request/refresh", "{}")
        await asyncio.sleep(0.05)
        marks.append(len(tx.sent))
    stop.set()
    await asyncio.wait_for(task, 5)
    return marks


def _client(lists: list[Any]) -> SimpleNamespace:
    """``lists``: one entry per poll, ``(devices, homes, complete)`` or an exception."""
    client = SimpleNamespace(
        device_list_complete=True,
        device_list_homes={},
        device_home={},
        async_list_room_groups=AsyncMock(return_value=[]),
        async_list_holidays=AsyncMock(return_value=[]),
    )
    queue = list(lists)

    async def _list() -> list[DanfossDevice]:
        step = queue.pop(0)
        if isinstance(step, Exception):
            raise step
        devices, client.device_home, client.device_list_complete = step
        return devices

    client.async_list_devices = _list
    return client


async def test_online_waits_for_the_first_read() -> None:
    tx = _Tx()
    ok = ([_head(1)], {"head1": "a"}, True)
    marks = await _run(_client([CloudError("down"), ok, CloudError("down")]), tx, 3)
    first = tx.sent[: marks[0]]
    assert not [p for t, p in first if t == f"{BASE}/bridge/state"]
    assert f"{BASE}/bridge/rooms" not in dict(first)
    assert json.loads(dict(first)[f"{BASE}/bridge/cloud"])["read"]["state"] == "starting"
    assert tx.all("bridge/state") == ["online", "offline"]  # once, then the clean stop
    states = [json.loads(p)["read"] for p in tx.all("bridge/cloud")]
    assert [(s["state"], s["failures"]) for s in states] == [
        ("starting", 1),
        ("ok", 0),
        ("degraded", 1),
    ]


async def test_partial_list_does_not_remove_a_home() -> None:
    tx = _Tx()
    whole = ([_head(1), _head(2)], {"head1": "a", "head2": "b"}, True)
    client = _client([whole, ([_head(1)], {"head1": "a"}, False)])
    client.async_list_holidays = AsyncMock(
        side_effect=[[{"gid": "a"}, {"gid": "b"}], [{"gid": "a"}]]
    )
    await _run(client, tx, 2)
    assert {e["friendly_name"] for e in tx.last("bridge/devices")} == {"H1", "H2"}
    assert set(tx.last("bridge/holidays")) == {"a", "b"}
    assert tx.last("bridge/cloud")["read"]["devices_kept"] == 1


async def test_a_kept_room_keeps_its_sensor() -> None:
    tx = _Tx()
    sensor = decode_device(
        {"devId": "s2", "name": "S2", "category": "wsdcg", "isOnline": True, "dps": {"1": 205}}
    )
    homes = {"head1": "a", "head2": "b", "s2": "b"}
    client = _client(
        [([_head(1), _head(2), sensor], homes, True), ([_head(1)], {"head1": "a"}, False)]
    )
    lists = client.async_list_devices

    async def _list() -> list[DanfossDevice]:
        devices: list[DanfossDevice] = await lists()
        client.device_list_homes = {gid: 1 for gid in set(client.device_home.values())}
        return devices

    client.async_list_devices = _list
    client.async_list_room_groups = AsyncMock(
        return_value=[Room("grp2", "Room", "pid", "b", ("head2",))]
    )
    client.async_list_rooms = AsyncMock(return_value=[])
    client.async_device_rooms = AsyncMock(
        side_effect=lambda gid: {"head2": "r2", "s2": "r2"} if gid == "b" else {"head1": "r1"}
    )
    await _run(client, tx, 2)
    assert [r[0]["sensor"] for r in map(json.loads, tx.all("bridge/rooms"))] == ["s2", "s2"]


def test_a_sensor_room_write_keeps_the_silent_home() -> None:
    tx = _Tx()
    daemon = StandaloneDanfoss2MqttDaemon(tx)
    one, two = {"s1": {"room_id": "r1"}}, {"s2": {"room_id": "r2"}}
    daemon.publish_sensor_rooms({**one, **two})
    daemon.publish_sensor_rooms(one, kept=frozenset({"s2"}))
    daemon.publish_sensor_rooms({"s1": {"room_id": "r3"}})  # after a write, between two polls
    assert tx.last("bridge/sensor_rooms") == {"s1": {"room_id": "r3"}, **two}


async def test_start_waits_for_a_complete_list_but_not_for_ever() -> None:
    tx = _Tx()
    part = ([_head(1)], {"head1": "a"}, False)
    marks = await _run(_client([([], {}, False), part, part, part]), tx, 4)
    before = [t for t, _ in tx.sent[: marks[1]]]
    assert f"{BASE}/bridge/devices" not in before and f"{BASE}/bridge/state" not in before
    assert tx.all("bridge/state")[0] == "online"
    assert tx.last("bridge/cloud")["read"]["state"] == "degraded"


async def test_no_home_answering_counts_as_a_failure() -> None:
    tx = _Tx()
    whole = ([_head(1)], {"head1": "a"}, True)
    await _run(_client([whole, ([], {}, False)]), tx, 2)
    assert len(tx.all("bridge/devices")) == 1
    assert tx.last("bridge/cloud")["read"]["failures"] == 1


async def test_a_failing_publish_does_not_end_the_bridge() -> None:
    whole = ([_head(1)], {"head1": "a"}, True)

    class _Broken(_Tx):
        def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
            if len(self.all("bridge/devices")) == 1 and topic.endswith("bridge/cloud"):
                self.sent.append((f"{BASE}/bridge/devices", "[]"))
                raise OSError("socket")
            super().publish(topic, payload, retain=retain)

    tx = _Broken()
    await _run(_client([whole, whole]), tx, 2)
    assert tx.all("bridge/cloud")  # the next poll ran


# --- 2. cloud-MQTT link ------------------------------------------------------------------------


def _link(state: str = STATE_CONNECTED, gateways: tuple[str, ...] = ("gw1",)) -> SimpleNamespace:
    link = SimpleNamespace(state=state, gateways=dict.fromkeys(gateways), started=0, stopped=0)
    link.connected = state == STATE_CONNECTED
    link.start = lambda: setattr(link, "started", link.started + 1)
    link.stop = lambda: setattr(link, "stopped", link.stopped + 1)
    return link


def _keeper(results: list[Any], heads_on: set[str]) -> tuple[CloudLinkKeeper, list[Any], list[Any]]:
    built: list[Any] = []
    attached: list[Any] = []

    async def _build() -> Any:
        result = results.pop(0)
        built.append(result)
        if isinstance(result, Exception):
            raise result
        return result

    return CloudLinkKeeper(_build, attached.append, lambda: heads_on), built, attached


async def test_a_link_missing_at_start_is_tried_again_with_a_growing_delay() -> None:
    link = _link()
    keeper, built, attached = _keeper([None, CloudError("down"), None, link], {"gw1"})
    await keeper.open(0)
    assert keeper.state == "waiting"
    await keeper.check(LINK_RETRY_S - 1)
    assert len(built) == 1
    await keeper.check(LINK_RETRY_S)
    assert len(built) == 2
    await keeper.check(2 * LINK_RETRY_S)  # the delay doubled
    assert len(built) == 2
    await keeper.check(3 * LINK_RETRY_S)
    await keeper.check(3 * LINK_RETRY_S + LINK_RETRY_MAX_S)
    assert keeper.link is link and link.started == 1 and attached == [link]
    await keeper.check(1e9)  # connected: left alone
    assert len(built) == 4


async def test_a_refused_link_is_replaced_much_later() -> None:
    old, new = _link(), _link()
    keeper, built, attached = _keeper([old, new], {"gw1"})
    await keeper.open(0)
    await keeper.check(10)
    old.state, old.connected = STATE_REFUSED, False
    await keeper.check(100)
    await keeper.check(100 + LINK_REFUSED_RETRY_S - 1)
    assert len(built) == 1
    await keeper.check(100 + LINK_REFUSED_RETRY_S)
    assert old.stopped == 1 and keeper.link is new
    assert attached == [old, None, new]


async def test_a_new_gateway_rebuilds_the_link() -> None:
    first, second = _link(), _link(gateways=("gw1", "gw2"))
    gateways = {"gw1"}
    keeper, _, _ = _keeper([first, second], gateways)
    await keeper.open(0)
    await keeper.check(10)
    gateways.add("gw2")
    await keeper.check(LINK_RETRY_S)
    assert keeper.link is second and first.stopped == 1


async def test_a_gateway_without_a_key_is_asked_less_and_less() -> None:
    link = _link()
    keeper, built, _ = _keeper([link, *(_link() for _ in range(100))], {"gw1", "gw2"})
    await keeper.open(0)
    for now in range(0, 86400, 30):
        await keeper.check(float(now))
    assert keeper.link is link and link.stopped == 0  # never reconnected for nothing
    assert len(built) < 15


async def test_a_partial_key_read_does_not_replace_a_better_link() -> None:
    whole = _link(gateways=("gw1", "gw2"))
    poorer = _link(gateways=("gw1", "gw3"))  # gw2's home gave no list
    better = _link(gateways=("gw1", "gw2", "gw3"))
    gateways = {"gw1", "gw2"}
    keeper, _, _ = _keeper([whole, poorer, better], gateways)
    await keeper.open(0)
    await keeper.check(10)
    gateways.add("gw3")
    await keeper.check(20)
    assert keeper.link is whole and whole.stopped == 0
    await keeper.check(1000)
    assert keeper.link is better


async def test_a_link_cancelled_while_starting_is_stopped() -> None:
    link = _link()
    keeper, _, _ = _keeper([link], {"gw1"})

    def _slow_start() -> None:
        time.sleep(0.2)
        link.started += 1

    link.start = _slow_start
    task = asyncio.create_task(keeper.open(0))
    await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await keeper.close()
    assert (link.started, link.stopped) == (1, 1)


async def test_a_link_that_cannot_start_is_dropped() -> None:
    link = _link()
    link.start = lambda: 1 / 0
    keeper, _, attached = _keeper([link], {"gw1"})
    await keeper.open(0)
    assert keeper.state == "waiting" and link.stopped == 1 and attached == [None]


async def test_each_reason_has_its_own_delay() -> None:
    old, new = _link(), _link()
    results: list[Any] = [old, *(None for _ in range(100))]
    keeper, built, _ = _keeper(results, {"gw1", "gw2"})  # gw2 never gets a key
    await keeper.open(0)
    for now in range(0, 86400, 30):
        await keeper.check(float(now))
    old.state, old.connected = STATE_REFUSED, False
    count = len(built)
    results[:] = [new]
    await keeper.check(86400)
    await keeper.check(86400 + LINK_REFUSED_RETRY_S - 1)
    assert len(built) == count
    await keeper.check(86400 + LINK_REFUSED_RETRY_S)
    assert keeper.link is new


async def test_a_link_refused_again_waits_longer() -> None:
    links = [_link(STATE_REFUSED) for _ in range(40)]
    keeper, built, _ = _keeper(list(links), {"gw1"})
    await keeper.open(0)
    for now in range(0, 86400, 30):
        await keeper.check(float(now))
    assert 15 < len(built) < 30


async def test_a_better_link_that_cannot_start_is_tried_again_soon() -> None:
    old, broken, good = _link(), _link(gateways=("gw1", "gw2")), _link(gateways=("gw1", "gw2"))
    broken.start = lambda: 1 / 0
    keeper, _, _ = _keeper([old, broken, good], {"gw1", "gw2"})
    await keeper.open(0)
    await keeper.check(100)
    assert keeper.link is None
    await keeper.check(130)
    assert keeper.link is good


async def test_a_refused_login_is_not_repeated() -> None:
    client: Any = SimpleNamespace(
        mqtt_identity={}, session={}, async_login=AsyncMock(side_effect=CloudAuthError("no"))
    )
    config = BridgeConfig(sign_key="s", ch_key="c", device_id="d")
    daemon = StandaloneDanfoss2MqttDaemon(_Tx())
    for _ in range(3):
        assert await bridge_daemon.build_cloud_mqtt_listener(config, client, daemon) is None
    assert client.async_login.await_count == 1


async def test_a_failed_rebuild_keeps_the_working_link() -> None:
    link = _link()
    gateways = {"gw1"}
    keeper, _, _ = _keeper([link, None], gateways)
    await keeper.open(0)
    gateways.add("gw2")
    await keeper.check(LINK_RETRY_S)
    assert keeper.link is link and link.stopped == 0


# --- 4. setpoint read back ---------------------------------------------------------------------


async def _read_back(daemon: Any, *answers: Any, heads: tuple[str, ...] = ("head1",)) -> AsyncMock:
    route = AsyncMock(side_effect=list(answers))
    client: Any = SimpleNamespace(async_get_device_dps=route)
    await read_back_setpoint(
        client, daemon, list(heads), {"118": 220, "16": 220}, (), (0.0, 0.0, 0.0)
    )
    return route


async def test_setpoint_is_published_once_the_cloud_shows_it(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock, tx = _Clock(monkeypatch), _Tx()
    daemon = _daemon(tx, _head(1))
    count = len(tx.all("H1"))
    route = await _read_back(
        daemon, CloudError("x"), {"118": 200, "171": 2000}, {"118": 220, "171": 2200}
    )
    assert route.await_count == 3
    assert len(tx.all("H1")) == count + 1  # nothing while the route showed the old value
    assert tx.last("H1")["occupied_heating_setpoint"] == 22.0
    room = tx.last("bridge/rooms")[0]
    assert (room["setpoint"], room["setpoints"]["comfort"]) == (22.0, 22.0)
    daemon.publish_fleet([_head(1)])  # the late list does not bring the old setpoint back
    assert tx.last("H1")["occupied_heating_setpoint"] == 22.0
    clock.now += PUSHED_DP_TTL_S + 1
    daemon.publish_fleet([_head(1)])
    assert tx.last("H1")["occupied_heating_setpoint"] == 20.0


async def test_setpoint_never_shown_is_never_published(monkeypatch: pytest.MonkeyPatch) -> None:
    _Clock(monkeypatch)
    tx = _Tx()
    daemon = _daemon(tx, _head(1))
    count = len(tx.sent)
    await _read_back(daemon, None, {"118": 200, "171": 2000}, {})
    assert len(tx.sent) == count


async def test_active_setpoint_behind_does_not_hide_a_newer_push(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _Clock(monkeypatch)
    tx = _Tx()
    daemon = _daemon(tx, _head(1))
    daemon._cloud_overlay["head1"] = HeadOverlay(device_fields={"setpoint": 22.0})
    behind = {"118": 220, "171": 2000}
    route = await _read_back(daemon, behind, behind, behind)
    assert route.await_count == 3
    assert tx.last("H1")["occupied_heating_setpoint"] == 22.0


async def test_each_head_stops_being_read_once_confirmed(monkeypatch: pytest.MonkeyPatch) -> None:
    _Clock(monkeypatch)
    tx = _Tx()
    daemon = _daemon(tx, _head(1), _head(2))
    done, late = {"118": 220, "171": 2200}, {"118": 200, "171": 2000}
    route = await _read_back(daemon, done, late, done, heads=("head1", "head2"))
    assert [c.args[0] for c in route.await_args_list] == ["head1", "head2", "head2"]


async def test_a_set_starts_the_read_back(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(bridge_daemon.read_back_setpoint, "__defaults__", ((), (0.0,)))
    tx = _Tx()
    heads = [_head(1), _head(2)]
    polled = (heads, {"head1": "a", "head2": "a"}, True)
    client = _client([polled, polled, polled])
    client.async_list_room_groups = AsyncMock(return_value=[_room("head1", "head2")])
    client.async_set_room_setpoint = AsyncMock(return_value="grp1")
    client.async_get_device_dps = AsyncMock(return_value={"118": 220, "171": 2200})
    stop = asyncio.Event()
    cfg = BridgeConfig(poll_interval=600, firmware_interval=0)
    task = asyncio.create_task(async_run_bridge(cfg, transport=tx, client=client, stop_event=stop))
    await asyncio.sleep(0.05)
    tx.subs[f"{BASE}/+/set"](f"{BASE}/H1/set", '{"occupied_heating_setpoint": 22}')
    await asyncio.sleep(0.1)
    stop.set()
    await asyncio.wait_for(task, 5)
    assert client.async_get_device_dps.await_count == 2
    assert tx.last("H1")["occupied_heating_setpoint"] == 22.0
    assert tx.last("H2")["occupied_heating_setpoint"] == 22.0


async def test_a_newer_list_replaces_a_read_back_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    _Clock(monkeypatch)
    tx = _Tx()
    daemon = _daemon(tx, _head(1))
    await _read_back(daemon, {"118": 220, "171": 2200})
    daemon.publish_fleet([_head(1)])  # late: still the value of before
    assert tx.last("H1")["occupied_heating_setpoint"] == 22.0
    # The schedule moves on before the 15 minutes are over.
    moved = _head(1, **{"2": "leaving_home", "118": 220, "171": 1700})
    daemon.publish_fleet([moved])
    assert tx.last("H1")["occupied_heating_setpoint"] == 17.0


async def test_two_commands_in_a_row(monkeypatch: pytest.MonkeyPatch) -> None:
    _Clock(monkeypatch)
    tx = _Tx()
    daemon = _daemon(tx, _head(1))
    daemon.apply_read_back("head1", {"118": 220, "171": 2200}, 22.0, asked_at=0)
    daemon.apply_read_back("head1", {"118": 190, "171": 1900}, 19.0, asked_at=0)
    for late in (2000, 2200):  # the list may go through both older values
        daemon.publish_fleet([_head(1, **{"171": late})])
        assert tx.last("H1")["occupied_heating_setpoint"] == 19.0
    daemon.publish_fleet([_head(1, **{"171": 2100})])
    assert tx.last("H1")["occupied_heating_setpoint"] == 21.0


async def test_late_list_with_a_value_only_pushed(monkeypatch: pytest.MonkeyPatch) -> None:
    clock, tx = _Clock(monkeypatch), _Tx()
    daemon = _daemon(tx, _head(1))
    daemon.apply_cloud_push("node1", {"171": 1700})
    clock.now += 1
    daemon.apply_read_back(
        "head1", {"118": 190, "171": 1900}, 19.0, asked_at=clock.now, earlier=(22.0,)
    )
    for late in (1700, 2200):  # pushed, then a command never read back
        daemon.publish_fleet([_head(1, **{"171": late})])
        assert tx.last("H1")["occupied_heating_setpoint"] == 19.0


async def test_only_the_commanded_setting_is_kept(monkeypatch: pytest.MonkeyPatch) -> None:
    _Clock(monkeypatch)
    tx = _Tx()
    daemon = _daemon(tx, _head(1))
    daemon.apply_read_back("head1", {"118": 220, "171": 2200}, 22.0, asked_at=0)
    daemon.publish_fleet([_head(1, **{"119": 160})])  # setback changed, comfort late
    room = tx.last("bridge/rooms")[0]
    assert room["setpoints"] == {"comfort": 22.0, "setback": 16.0}


async def test_a_list_that_caught_up_is_followed_again(monkeypatch: pytest.MonkeyPatch) -> None:
    _Clock(monkeypatch)
    tx = _Tx()
    daemon = _daemon(tx, _head(1))
    daemon.apply_read_back("head1", {"118": 220, "171": 2200}, 22.0, asked_at=0)
    daemon.publish_fleet([_head(1, **{"118": 220, "171": 2200})])
    daemon.publish_fleet([_head(1)])  # set back to 20 elsewhere
    assert tx.last("H1")["occupied_heating_setpoint"] == 20.0


async def test_a_report_received_during_the_read_stays(monkeypatch: pytest.MonkeyPatch) -> None:
    clock, tx = _Clock(monkeypatch), _Tx()
    daemon = _daemon(tx, _head(1))
    asked_at = clock.now
    clock.now += 1
    daemon.apply_cloud_push("node1", {"171": 1800})
    daemon.apply_read_back("head1", {"118": 220, "171": 2200}, 22.0, asked_at=asked_at)
    assert tx.last("H1")["occupied_heating_setpoint"] == 18.0


async def test_a_network_error_does_not_end_the_read_back(monkeypatch: pytest.MonkeyPatch) -> None:
    _Clock(monkeypatch)
    tx = _Tx()
    daemon = _daemon(tx, _head(1))
    await _read_back(daemon, OSError("timeout"), {"118": 220, "171": 2200})
    assert tx.last("H1")["occupied_heating_setpoint"] == 22.0


async def test_per_mode_setpoints_reach_the_room(monkeypatch: pytest.MonkeyPatch) -> None:
    _Clock(monkeypatch)
    tx = _Tx()
    daemon = _daemon(tx, _head(1))
    daemon.apply_read_back("head1", {"118": 220, "171": 2000}, 22.0, asked_at=0)
    room = tx.last("bridge/rooms")[0]
    assert (room["setpoint"], room["setpoints"]["comfort"]) == (20.0, 22.0)


# --- 5 and 6. mode and room heating ------------------------------------------------------------


def test_mode_and_setpoint_of_one_report_go_together(monkeypatch: pytest.MonkeyPatch) -> None:
    _Clock(monkeypatch)
    tx = _Tx()
    daemon = _daemon(tx, _head(1))
    daemon.apply_cloud_push("node1", {"2": "leaving_home", "171": 1700})
    room = tx.last("bridge/rooms")[0]
    assert (room["mode"], room["setpoint"]) == ("leaving_home", 17.0)


@pytest.mark.parametrize("value", [0, 9900, True, "1700", float("nan"), None])
def test_a_setpoint_out_of_range_is_left_out(value: Any) -> None:
    assert decode_pushed_dps({"171": value}) == {}


@pytest.mark.parametrize("mode", ["at_home", "leaving_home", "holiday", "manual", "pause"])
def test_pushed_mode(mode: str) -> None:
    assert decode_pushed_dps({"2": mode}) == {"mode": mode}


@pytest.mark.parametrize("value", [574, "unknown", None, True, ["at_home"]])
def test_a_mode_out_of_schema_is_left_out(value: Any) -> None:
    assert decode_pushed_dps({"2": value}) == {}


def test_a_push_updates_the_mode_and_the_room(monkeypatch: pytest.MonkeyPatch) -> None:
    clock, tx = _Clock(monkeypatch), _Tx()
    daemon = _daemon(tx, _head(1), _head(2))
    daemon.apply_cloud_push("node1", {"2": "leaving_home", "3": "Heat"})
    room = tx.last("bridge/rooms")[0]
    assert (room["mode"], room["heating"]) == ("leaving_home", True)
    count = len(tx.all("bridge/rooms"))
    daemon.apply_cloud_push("node1", {"170": 40})  # nothing a room shows
    assert len(tx.all("bridge/rooms")) == count
    clock.now += PUSHED_DP_TTL_S + 1
    daemon.publish_fleet([_head(1), _head(2)])
    room = tx.last("bridge/rooms")[0]
    assert (room["mode"], room["heating"]) == ("at_home", False)
