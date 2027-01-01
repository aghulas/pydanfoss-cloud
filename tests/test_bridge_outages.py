"""Outages of ``danfoss2mqtt``: spaced logins, reason published, quiet logs."""

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

import pytest
import requests

from pydanfoss_cloud import client as client_mod
from pydanfoss_cloud._tuya.http import TuyaApiError, TuyaHttpClient
from pydanfoss_cloud.bridge_daemon import BridgeConfig, async_run_bridge
from pydanfoss_cloud.bridge_health import ReadHealth, failure_reason
from pydanfoss_cloud.client import (
    LOGIN_RETRY_MAX_S,
    LOGIN_RETRY_S,
    CloudAuthError,
    CloudClient,
    CloudError,
    LoginPostponedError,
)
from pydanfoss_cloud.decode import decode_device
from pydanfoss_cloud.session_store import save_session

BASE = "danfoss2mqtt"
SESSION = {"sid": "sid", "ecode": "ecode", "uid": "uid", "partnerIdentity": "pid"}
REFUSED = TuyaApiError("USER_PASSWD_WRONG", "no", {})
FLOOD = TuyaApiError("REQUEST_TOO_FREQUENTLY", "later", {})
DEVICE = {"devId": "head1", "name": "H1", "category": "wk", "isOnline": True, "dps": {"24": 200}}


class _Tx:
    def __init__(self) -> None:
        self.sent: list[tuple[str, str]] = []
        self.subs: dict[str, Any] = {}

    def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
        self.sent.append((topic, payload))

    def subscribe(self, topic: str, callback: Any) -> None:
        self.subs[topic] = callback

    def docs(self, suffix: str) -> list[Any]:
        return [json.loads(p) for t, p in self.sent if t == f"{BASE}/{suffix}"]


class _Cloud:
    """The cloud behind a real ``CloudClient``: counts the logins, answers or raises."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.now = 1000.0
        self.logins = 0
        self.login_takes = 0.0
        self.login_error: Exception | None = None
        self.request_error: Exception | None = None
        monkeypatch.setattr(client_mod, "monotonic", lambda: self.now, raising=False)
        monkeypatch.setattr(client_mod, "login", self._login)
        monkeypatch.setattr(TuyaHttpClient, "request", self._request)

    def _login(self, *_a: Any, **_k: Any) -> dict[str, str]:
        self.logins += 1
        time.sleep(self.login_takes)
        if self.login_error is not None:
            raise self.login_error
        return dict(SESSION)

    def _request(self, api: str, *_a: Any, **_k: Any) -> Any:
        if self.request_error is not None:
            raise self.request_error
        if api == "tuya.m.location.list":
            return [{"groupId": 1, "name": "Home"}]
        return [DEVICE] if api == "tuya.m.my.group.device.list" else []


@pytest.fixture
def cloud(monkeypatch: pytest.MonkeyPatch) -> _Cloud:
    return _Cloud(monkeypatch)


def _client(**kw: Any) -> CloudClient:
    return CloudClient("a@example.org", "pw", "33", "sign", "dev1", "ch", **kw)


async def _bridge(tx: _Tx, steps: list[Callable[[], None]], **config: Any) -> None:
    """Run the bridge: one poll, then one refresh after each step."""
    stop = asyncio.Event()
    cfg = BridgeConfig(
        username="a@example.org",
        password="pw",
        sign_key="sign",
        ch_key="ch",
        device_id="dev1",
        poll_interval=600,
        firmware_interval=0,
        **config,
    )
    task = asyncio.create_task(async_run_bridge(cfg, transport=tx, stop_event=stop))
    await asyncio.sleep(0.1)
    for step in steps:
        step()
        tx.subs[f"{BASE}/bridge/request/+"](f"{BASE}/bridge/request/refresh", "{}")
        await asyncio.sleep(0.1)
    stop.set()
    await asyncio.wait_for(task, 5)


def _nothing() -> None:
    pass


# --- login errors --------------------------------------------------------------------------------


@pytest.mark.parametrize("code", ["REQUEST_TOO_FREQUENTLY", "SYSTEM_ERROR", "503", 500])
@pytest.mark.parametrize("expired", [False, True])
async def test_a_temporary_login_error_is_not_a_refusal(
    cloud: _Cloud, code: str | int, expired: bool
) -> None:
    cloud.login_error = TuyaApiError(code, "later", {})
    cloud.request_error = TuyaApiError("SESSION_EXPIRED", "", {})
    client = _client(sid="old", ecode="old") if expired else _client()
    with pytest.raises(CloudError) as err:
        await client.async_get_homes()
    assert not isinstance(err.value, CloudAuthError)
    assert cloud.logins == 1


@pytest.mark.parametrize("code", ["USER_PASSWD_WRONG", "SIGN_INVALID", "NEVER_SEEN", "5", None])
async def test_any_other_login_error_is_a_refusal(cloud: _Cloud, code: str | None) -> None:
    cloud.login_error = TuyaApiError(code, "no", {})
    with pytest.raises(CloudAuthError):
        await _client().async_login()


# --- spaced logins -------------------------------------------------------------------------------


async def test_failed_logins_are_spaced_more_and_more(cloud: _Cloud) -> None:
    client = _client(space_logins=True)
    cloud.login_error = requests.ConnectionError("down")
    with pytest.raises(requests.ConnectionError):
        await client.async_get_homes()
    delay, delays = LOGIN_RETRY_S, []
    for _ in range(6):
        cloud.now += delay - 1
        with pytest.raises(LoginPostponedError):
            await client.async_get_homes()
        cloud.now += 1
        with pytest.raises(requests.ConnectionError):
            await client.async_get_homes()
        delays.append(delay)
        delay = min(delay * 2, LOGIN_RETRY_MAX_S)
    assert delays == [60, 120, 240, 480, 900, 900]
    assert cloud.logins == 7
    cloud.now += delay
    cloud.login_error = None
    assert await client.async_get_homes()
    # A success starts the delays again from the first.
    cloud.login_error = FLOOD
    with pytest.raises(CloudError):
        await client.async_login()
    cloud.now += LOGIN_RETRY_S
    cloud.login_error = None
    await client.async_login()


async def test_requests_at_the_same_time_make_one_failed_login(cloud: _Cloud) -> None:
    cloud.login_error = REFUSED
    cloud.login_takes = 0.1  # the other requests fail meanwhile
    cloud.request_error = TuyaApiError("SESSION_EXPIRED", "", {})
    client = _client(space_logins=True, sid="old", ecode="old")
    results = await asyncio.gather(
        *(client.async_get_homes() for _ in range(5)), return_exceptions=True
    )
    assert all(isinstance(r, CloudError) for r in results)
    assert cloud.logins == 1


@pytest.mark.parametrize("expired", [False, True])
@pytest.mark.parametrize("space", [False, True])
async def test_requests_at_the_same_time_share_one_login(
    cloud: _Cloud, monkeypatch: pytest.MonkeyPatch, expired: bool, space: bool
) -> None:
    cloud.login_takes = 0.1  # the other requests fail meanwhile
    used: list[str] = []

    def _request(self: TuyaHttpClient, *_a: Any, **_k: Any) -> Any:
        used.append(self.sid)
        if self.sid == "old":
            raise TuyaApiError("SESSION_EXPIRED", "", {})
        return [{"groupId": 1, "name": "Home"}]

    monkeypatch.setattr(TuyaHttpClient, "request", _request)
    old = {"sid": "old", "ecode": "old"} if expired else {}
    client = _client(space_logins=space, **old)
    first = [client.async_get_homes() for _ in range(5)]
    if not expired:  # a login already under way serves the requests that need one
        first.insert(0, client.async_login())
    await asyncio.gather(*first)
    assert cloud.logins == 1
    assert used.count("old") == (5 if expired else 0)
    await client.async_login()  # asked for: always sent
    assert cloud.logins == 2


async def test_a_late_failure_on_the_old_session_does_not_log_in_again(
    cloud: _Cloud, monkeypatch: pytest.MonkeyPatch
) -> None:
    started, release = threading.Event(), threading.Event()

    def _request(self: TuyaHttpClient, *_a: Any, **_k: Any) -> Any:
        if self.sid == "old":
            started.set()
            release.wait(5)
            raise TuyaApiError("SESSION_EXPIRED", "", {})
        return []

    monkeypatch.setattr(TuyaHttpClient, "request", _request)
    client = _client(sid="old", ecode="old")
    late = asyncio.create_task(client.async_get_homes())
    await asyncio.to_thread(started.wait, 5)
    await client.async_login()
    release.set()
    assert await late == []
    assert cloud.logins == 1


async def test_logins_are_not_spaced_unless_asked(cloud: _Cloud) -> None:
    cloud.login_error = REFUSED
    client = _client()
    for _ in range(3):
        with pytest.raises(CloudAuthError):
            await client.async_get_homes()
    assert cloud.logins == 3


@pytest.mark.parametrize("listen", [False, True])
async def test_refreshes_and_commands_do_not_log_in_again(cloud: _Cloud, listen: bool) -> None:
    cloud.login_error = REFUSED
    tx = _Tx()

    def _ask_schedule() -> None:
        request = {"target": {"type": "room", "id": "1"}, "transaction": 7}
        topic = f"{BASE}/bridge/request/get_schedule"
        tx.subs[f"{BASE}/bridge/request/+"](topic, json.dumps(request))

    await _bridge(tx, [_nothing, _ask_schedule, _nothing], cloud_mqtt_listen=listen)
    assert cloud.logins == 1
    docs = tx.docs("bridge/cloud")
    assert [d["read"]["failures"] for d in docs] == [1, 2, 3, 4]
    assert {d["reason"] for d in docs} == {"login_refused"}  # also while waiting
    assert tx.docs("bridge/response/get_schedule")[0]["status"] == "error"


async def test_the_bridge_comes_back_after_the_wait(cloud: _Cloud) -> None:
    cloud.login_error = FLOOD
    tx = _Tx()

    def _later() -> None:
        cloud.now += LOGIN_RETRY_S
        cloud.login_error = None

    await _bridge(tx, [_nothing, _later])
    assert cloud.logins == 2
    assert [d["reason"] for d in tx.docs("bridge/cloud")] == ["cloud", "cloud", None]
    assert (f"{BASE}/bridge/state", "online") in tx.sent


async def test_failed_reads_with_a_session_are_not_spaced(cloud: _Cloud, tmp_path: Any) -> None:
    save_session(tmp_path, "a@example.org", "dev1", SESSION, {"uid": "u", "partner_identity": "p"})
    cloud.request_error = requests.ConnectionError("down")
    tx = _Tx()

    def _back() -> None:
        cloud.request_error = None

    await _bridge(tx, [_nothing, _back], state_dir=tmp_path)  # the clock did not move
    assert cloud.logins == 0
    assert [d["reason"] for d in tx.docs("bridge/cloud")] == ["network", "network", None]


# --- reason and logs -----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("err", "reason"),
    [
        (CloudAuthError("no"), "login_refused"),
        (CloudError("flood"), "cloud"),
        (requests.HTTPError("502"), "cloud"),
        (requests.exceptions.JSONDecodeError("bad", "", 0), "cloud"),
        (json.JSONDecodeError("bad", "", 0), "cloud"),
        (requests.ConnectionError("down"), "network"),
        (requests.Timeout("slow"), "network"),
        (TimeoutError(), "network"),
        (KeyError("bug"), None),
    ],
)
def test_failure_reason(err: Exception, reason: str | None) -> None:
    assert failure_reason(err) == reason
    postponed = LoginPostponedError("later")
    postponed.__cause__ = err
    assert failure_reason(postponed) == reason


def test_reason_is_cleared_by_a_good_read() -> None:
    health = ReadHealth(stale_after_s=100, started=0)
    assert health.payload(1, {})["reason"] is None
    health.failed("network")
    assert health.payload(1, {})["reason"] == "network"
    health.succeeded(now=2, at=2)
    assert health.payload(3, {})["reason"] is None


async def _polls(tx: _Tx, steps: list[Any], rooms: Any = None) -> None:
    """Run the bridge on a scripted device list: an exception, or whether the list is complete."""
    queue = list(steps)
    client = SimpleNamespace(device_list_complete=True, device_home={"head1": "1"})

    async def _list() -> list[Any]:
        step = queue.pop(0)
        if isinstance(step, Exception):
            raise step
        client.device_list_complete = step
        return [decode_device(DEVICE)]

    async def _none(*_a: Any) -> list[Any]:
        return []

    client.async_list_devices = _list
    client.async_list_room_groups = client.async_list_holidays = rooms or _none
    stop = asyncio.Event()
    cfg = BridgeConfig(poll_interval=600, firmware_interval=0)
    task = asyncio.create_task(
        async_run_bridge(cfg, transport=tx, client=client, stop_event=stop)  # type: ignore[arg-type]
    )
    for step in range(len(steps)):
        if step:
            tx.subs[f"{BASE}/bridge/request/+"](f"{BASE}/bridge/request/refresh", "{}")
        await asyncio.sleep(0.05)
    stop.set()
    await asyncio.wait_for(task, 5)


async def test_one_warning_per_series_and_one_line_at_recovery(
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, "pydanfoss_cloud.bridge_daemon")
    down, bug = requests.ConnectionError("down"), KeyError("bug")
    await _polls(_Tx(), [down, CloudError("flood"), bug, bug, down, True, down])
    lines = [
        (r.levelname, bool(r.exc_info))
        for r in caplog.records
        if "could not read the cloud" in r.message
        or "poll cycle failed" in r.message
        or "read again" in r.message
    ]
    assert lines == [("WARNING", False), ("ERROR", True), ("INFO", False), ("WARNING", False)]
    assert "after 5 failed poll(s)" in caplog.text


async def test_rooms_and_holidays_refused_are_said_once_each(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async def _refused() -> None:
        raise CloudError("flood")

    tx = _Tx()
    await _polls(tx, [True, True, True], rooms=_refused)
    said = [r for r in caplog.records if "this cycle" in r.message]
    assert [(r.levelname, bool(r.exc_info)) for r in said] == [("WARNING", False)] * 2
    assert [d["reason"] for d in tx.docs("bridge/cloud")] == [None] * 3  # the devices were read


async def test_an_outage_does_not_use_up_the_reads_of_a_partial_first_list() -> None:
    tx, down = _Tx(), CloudError("down")
    await _polls(tx, [down, down, down, False, False])
    assert tx.docs("bridge/devices") == []
    tx = _Tx()
    await _polls(tx, [down, down, down, False, False, False])
    assert len(tx.docs("bridge/devices")) == 1
