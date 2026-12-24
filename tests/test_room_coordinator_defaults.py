"""Site template of room settings (``default_room_settings``) of the coordinator (synthetic data).

21/12/2026: the upper bound stayed at the factory 35 °C on 13 heads because it was forgotten room
by room. These tests pin the template: validated at start, merged into a new room's ``desired`` at
``room/create`` (no head written then), sent once when the room is armed and its members online,
and never applied to a room that already exists.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from pydanfoss_cloud.bridge_daemon import _topic_matches
from pydanfoss_cloud.room_coordinator import (
    RoomCoordinator,
    build_arg_parser,
    load_coordinator_config,
    main,
    validate_default_room_settings,
)
from pydanfoss_cloud.room_store import RoomStore

BASE = "danfoss-rooms"
ROOMS = f"{BASE}/bridge/rooms"
DEFAULTS = {"max_setpoint": 22.0, "child_lock": True}


class FakeTransport:
    def __init__(self, *, echo: bool = False) -> None:
        self.published: list[tuple[str, str, bool]] = []
        self._subs: list[tuple[str, Any]] = []
        self.echo = echo

    def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
        self.published.append((topic, payload, retain))
        if self.echo and topic.startswith("zigbee2mqtt/") and topic.endswith("/set"):
            # The head applies the command and reports it back (Zigbee2MQTT state message).
            self.inject(topic.removesuffix("/set"), payload)

    def subscribe(self, topic: str, callback: Any) -> None:
        self._subs.append((topic, callback))

    def inject(self, topic: str, payload: Any) -> None:
        text = payload if isinstance(payload, str) else json.dumps(payload)
        for sub, cb in self._subs:
            if _topic_matches(sub, topic):
                cb(topic, text)

    def all(self, topic: str) -> list[str]:
        return [p for t, p, _r in self.published if t == topic]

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


def _desc(friendly: str, ieee: str) -> dict[str, Any]:
    return {
        "friendly_name": friendly,
        "ieee_address": ieee,
        "definition": {"vendor": "Danfoss", "model": "014G2461"},
    }


FACTORY = {
    "max_heat_setpoint_limit": 35.0,
    "min_heat_setpoint_limit": 5.0,
    "keypad_lockout": "unlock",
}


def _start(
    store: RoomStore | None = None,
    *,
    defaults: dict[str, Any] | None = None,
    armed: tuple[str, ...] = (),
    reconcile_drift: bool = False,
) -> tuple[FakeTransport, RoomCoordinator, RoomStore]:
    store = store if store is not None else RoomStore()
    tx = FakeTransport(echo=True)
    coord = RoomCoordinator(
        tx,
        store,
        armed_rooms=armed,
        allow_runtime_arming=True,
        default_room_settings=defaults if defaults is not None else DEFAULTS,
        setpoint_timeout_s=0.5,
        setpoint_retries=0,
        tick_interval_s=0.0,
        relay_shadow=False,
        reconcile_drift=reconcile_drift,
    )
    coord.start()
    tx.inject("zigbee2mqtt/bridge/devices", [_desc("head_a", "0xA1"), _desc("head_b", "0xA2")])
    for head in ("head_a", "head_b"):
        tx.inject(f"zigbee2mqtt/{head}", FACTORY)
    return tx, coord, store


def _create(tx: FakeTransport, **extra: Any) -> dict[str, Any]:
    payload = {"name": "Salle A", "room_id": "r1", "members": ["0xA1", "0xA2"], **extra}
    tx.inject(f"{BASE}/bridge/request/room/create", payload)
    return tx.response("room/create")


def _join(coord: RoomCoordinator) -> None:
    for thread in list(coord._jobs):  # noqa: SLF001
        thread.join(timeout=5.0)


def _view(tx: FakeTransport, room_id: str) -> dict[str, Any]:
    return {v["group_id"]: v for v in json.loads(tx.all(ROOMS)[-1])}[room_id]


# --- validation --------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad",
    [
        {"max_setpoint": 40.0},
        {"max_setpoint": 21.3},
        {"min_setpoint": 23.0, "max_setpoint": 20.0},
        {"child_lock": "yes"},
        {"viewing_direction": True},
        ["max_setpoint"],
        "{not json",
    ],
)
def test_invalid_template_refused_at_start(bad: Any) -> None:
    with pytest.raises(ValueError, match="default_room_settings"):
        validate_default_room_settings(bad)
    with pytest.raises(ValueError, match="default_room_settings"):
        RoomCoordinator(FakeTransport(), RoomStore(), default_room_settings=bad)  # type: ignore[arg-type]


def test_template_empty_by_default_and_read_from_options(tmp_path: Path) -> None:
    args = build_arg_parser().parse_args([])
    assert load_coordinator_config(args).default_room_settings == {}
    opts = tmp_path / "options.json"
    opts.write_text(json.dumps({"default_room_settings": {"max_setpoint": 22}}), encoding="utf-8")
    cfg = load_coordinator_config(args, options_path=opts)
    assert cfg.default_room_settings == {"max_setpoint": 22.0}
    cli = build_arg_parser().parse_args(["--default-room-settings", '{"preheat": true}'])
    assert load_coordinator_config(cli).default_room_settings == {"preheat": True}


def test_main_stops_on_an_invalid_template(tmp_path: Path) -> None:
    opts = tmp_path / "options.json"
    opts.write_text(json.dumps({"default_room_settings": {"max_setpoint": 99}}), encoding="utf-8")
    assert main(["--options", str(opts), "--dry-run"]) == 2


# --- room/create -------------------------------------------------------------------------------


def test_create_stores_the_defaults_and_writes_no_head() -> None:
    tx, _coord, store = _start()
    reply = _create(tx)
    assert reply["status"] == "ok"
    assert reply["settings"] == DEFAULTS
    assert reply["room"]["desired"] == DEFAULTS
    assert reply["room"]["settings_pending"] is True
    assert store.get("r1").settings_pending is True
    view = _view(tx, "r1")
    assert view["desired"] == DEFAULTS
    assert view["settings_pending"] is True
    assert tx.sets() == []


def test_create_with_overrides_or_without_defaults() -> None:
    tx, _coord, store = _start()
    reply = _create(tx, settings={"max_setpoint": 24.0, "window_detection": True})
    assert reply["settings"] == {"max_setpoint": 24.0, "child_lock": True, "window_detection": True}

    tx.inject(
        f"{BASE}/bridge/request/room/create",
        {"name": "Salle B", "room_id": "r2", "apply_defaults": False},
    )
    reply = tx.response("room/create")
    assert reply["settings"] == {}
    assert store.get("r2").desired == {}
    assert store.get("r2").settings_pending is False


def test_invalid_override_creates_nothing() -> None:
    tx, _coord, store = _start()
    reply = _create(tx, settings={"min_setpoint": 23.0})  # above the template's 22 °C upper bound
    assert reply["status"] == "error"
    assert "min_setpoint" in reply["error"]
    assert len(store) == 0
    assert _create(tx, apply_defaults="no")["status"] == "error"
    assert _create(tx, settings={"viewing_direction": True})["status"] == "error"
    assert len(store) == 0


def test_empty_template_keeps_todays_behaviour() -> None:
    tx, _coord, store = _start(defaults={})
    reply = _create(tx)
    assert reply["settings"] == {}
    assert store.get("r1").desired == {}
    assert "settings_pending" not in reply["room"]


def test_existing_room_untouched_by_a_template_change(tmp_path: Path) -> None:
    path = tmp_path / "rooms.json"
    store = RoomStore(path)
    store.create("Salle A", "zigbee2mqtt", members=["0xA1", "0xA2"], room_id="r1")
    tx, coord, _store = _start(RoomStore(path).load(), armed=("r1",))
    coord.tick()
    _join(coord)
    assert tx.sets() == []
    assert RoomStore(path).load().get("r1").desired == {}


# --- applied once the room is armed and online -------------------------------------------------


def test_settings_sent_once_when_armed_and_online() -> None:
    tx, coord, store = _start()
    _create(tx)
    coord.tick()
    assert tx.sets() == []  # not armed: nothing sent, still pending
    assert store.get("r1").settings_pending is True

    tx.inject("zigbee2mqtt/head_b/availability", "offline")
    tx.inject(f"{BASE}/bridge/request/room/arm", {"room_id": "r1"})
    coord.tick()
    assert tx.sets() == []  # a member offline: wait
    assert store.get("r1").settings_pending is True

    tx.inject("zigbee2mqtt/head_b/availability", "online")
    coord.tick()
    assert store.get("r1").settings_pending is False
    _join(coord)
    want = {"max_heat_setpoint_limit": 22.0, "keypad_lockout": "lock"}
    assert sorted(t for t, b in tx.sets() if b == want) == [
        "zigbee2mqtt/head_a/set",
        "zigbee2mqtt/head_b/set",
    ]
    reply = tx.response("room/apply-defaults")
    assert reply["job_status"] == "applied"
    assert reply["settings"] == DEFAULTS
    assert {h["status"] for h in reply["heads"]} == {"applied"}

    sent = len(tx.sets())
    coord.tick()
    _join(coord)
    assert len(tx.sets()) == sent  # once only


def test_pending_flag_survives_a_restart(tmp_path: Path) -> None:
    path = tmp_path / "rooms.json"
    tx, coord, _store = _start(RoomStore(path))
    _create(tx)
    coord.stop()
    reloaded = RoomStore(path).load()
    assert reloaded.get("r1").settings_pending is True
    assert reloaded.get("r1").desired == DEFAULTS


def test_preheat_from_the_template_waits_for_a_schedule() -> None:
    tx, coord, store = _start(defaults={"preheat": True, "max_setpoint": 22.0}, armed=("r1",))
    _create(tx)
    assert store.get("r1").desired["preheat"] is True
    coord.tick()
    _join(coord)
    assert tx.sets()  # the bound is sent
    assert not any("programming_operation_mode" in b for _t, b in tx.sets())
    assert tx.response("room/apply-defaults")["settings"] == {"max_setpoint": 22.0}


def test_preheat_waits_for_a_schedule_with_drift_reconciliation_on() -> None:
    """Drift reconciliation must not send the ``preheat`` the one-off job holds back."""
    tx, coord, _store = _start(
        defaults={"preheat": True, "max_setpoint": 22.0}, armed=("r1",), reconcile_drift=True
    )
    for head in ("head_a", "head_b"):
        tx.inject(f"zigbee2mqtt/{head}", {"programming_operation_mode": "setpoint"})
    _create(tx)
    for _ in range(3):
        coord.tick()
        _join(coord)
    assert not any("programming_operation_mode" in b for _t, b in tx.sets())
    # One write per head: the reconciler does not repeat what the job sends.
    assert len(tx.sets()) == 2


def test_drift_reconciliation_waits_for_the_pending_settings() -> None:
    tx, coord, store = _start(armed=("r1",), reconcile_drift=True)
    _create(tx)
    store.update_desired("r1", {"setpoint": 19.0})
    tx.inject("zigbee2mqtt/head_a", {"occupied_heating_setpoint": 17.0})
    tx.inject("zigbee2mqtt/head_b/availability", "offline")
    coord.tick()
    assert store.get("r1").settings_pending is True
    # Only the setting keys wait; the rest of the desired state is still held.
    assert tx.sets() == [("zigbee2mqtt/head_a/set", {"occupied_heating_setpoint_scheduled": 19.0})]


# --- weekly valve exercise ---------------------------------------------------------------------

SITE = {"max_setpoint": 22.0, "exercise_day": "saturday", "exercise_time": "10:00"}


def test_exercise_from_the_template_with_a_room_exception() -> None:
    tx, coord, store = _start(defaults=SITE, armed=("r1",))
    _create(tx, settings={"exercise_day": "wednesday"})
    assert store.get("r1").desired == {**SITE, "exercise_day": "wednesday"}
    coord.tick()
    _join(coord)
    want = {
        "max_heat_setpoint_limit": 22.0,
        "day_of_week": "wednesday",
        "trigger_time": "10:00",
    }
    assert [b for _t, b in tx.sets()] == [want, want]
    assert tx.response("room/apply-defaults")["job_status"] == "applied"


def test_numeric_exercise_time_refused_everywhere() -> None:
    with pytest.raises(ValueError, match="exercise_time"):
        validate_default_room_settings({"exercise_time": 600})
    tx, _coord, store = _start(defaults=SITE, armed=("r1",))
    assert _create(tx, settings={"exercise_time": 600})["status"] == "error"
    assert len(store) == 0


def _set_settings(tx: FakeTransport, coord: RoomCoordinator, **settings: Any) -> dict[str, Any]:
    payload = {"room_id": "r1", "settings": settings}
    tx.inject(f"{BASE}/bridge/request/room/set-settings", payload)
    _join(coord)
    return tx.response("room/set-settings")


def test_set_settings_on_an_existing_room_writes_only_what_differs() -> None:
    tx, coord, store = _start(defaults={}, armed=("r1",))
    _create(tx)
    exercise = {"day_of_week": "saturday", "trigger_time": "10:00"}
    tx.inject("zigbee2mqtt/head_a", exercise)
    tx.inject("zigbee2mqtt/head_b", {**exercise, "trigger_time": "undefined"})
    reply = _set_settings(tx, coord, exercise_day="saturday", exercise_time="10:00")
    assert reply["job_status"] == "applied"
    assert tx.sets() == [("zigbee2mqtt/head_b/set", {"trigger_time": "10:00"})]
    assert store.get("r1").desired == {"exercise_day": "saturday", "exercise_time": "10:00"}


def test_set_settings_reports_a_head_that_did_not_take_the_exercise() -> None:
    tx, coord, _store = _start(defaults={}, armed=("r1",))
    _create(tx)
    tx.echo = False
    for head in ("head_a", "head_b"):
        tx.inject(f"zigbee2mqtt/{head}", {"trigger_time": "undefined"})
    reply = _set_settings(tx, coord, exercise_time="10:00")
    assert reply["job_status"] != "applied"
    assert all(h["status"] != "applied" for h in reply["heads"])
