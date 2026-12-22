"""Synthetic tests for the boiler relay drive decision (pure, no transport, no real ids).

Installation premise (design §5.1, §8): relay OFF = circuit in standby, relay ON = circuit runs;
the safe state is ON.
"""

from __future__ import annotations

import ast
from pathlib import Path
from typing import Any

import pytest

from pydanfoss_cloud import relay_drive as rd
from pydanfoss_cloud.relay_drive import (
    ALARM_CANNOT_SEND,
    ALARM_DECISION_UNKNOWN,
    ALARM_EXTERNAL_CHANGE,
    ALARM_NOT_FOLLOWING,
    ALARM_OFF_WITH_DEMAND,
    ALARM_ON_WITHOUT_DEMAND,
    ALARM_RATE_LIMITED,
    ALARM_RELAY_STATE_UNKNOWN,
    ALARM_RELAY_UNAVAILABLE,
    ALARM_SOURCE_OFFLINE,
    DriveSettings,
    RelayDriver,
    parse_fail_state,
)

ON, OFF = True, False


class Relay:
    """A simulated relay that follows (or not) what it is sent, and the driver around it."""

    def __init__(self, *, armed: bool = True, follows: bool = True, **settings: Any) -> None:
        self.driver = RelayDriver(armed=armed, settings=DriveSettings(**settings))
        self.state: bool | None = OFF
        self.seen_at: float | None = 0.0
        self.follows = follows
        self.available: bool | None = True
        self.source_online: bool | None = True
        self.connected: bool | None = True
        self.sent: list[tuple[float, bool]] = []

    def step(self, now: float, wanted: bool | None, baseline: bool | None = None) -> list[bool]:
        cmds = self.driver.step(
            now,
            wanted=wanted,
            baseline=wanted if baseline is None else baseline,
            reported=self.state if self.available is not False else None,
            present=True,
            available=self.available,
            source_online=self.source_online,
            connected=self.connected,
            relay_seen_at=self.seen_at,
            wall_ts=1_766_300_000 + now,
        )
        for c in cmds:
            self.sent.append((now, c))
            if self.follows:
                self.state = c
                self.seen_at = now
        return cmds

    @property
    def status(self) -> dict[str, Any]:
        return self.driver.status()


def test_follows_demand_and_confirms() -> None:
    r = Relay()
    assert r.step(0, ON) == [ON]
    r.step(15, ON)
    assert r.status["last_result"] == "confirmed"
    assert r.status["commanded"] == "ON" and r.status["reported"] == "ON"
    assert r.status["pending"] is None
    assert r.step(400, OFF) == [OFF]  # 400 s after the last switch: allowed
    r.step(415, OFF)
    assert r.status["reported"] == "OFF" and r.status["alarms"] == []


def test_unarmed_driver_never_commands_but_says_what_it_would_do() -> None:
    r = Relay(armed=False)
    for t, w in [(0, ON), (400, OFF), (800, ON), (2000, None), (5000, None)]:
        assert r.step(t, w) == []
    st = r.status
    assert st["armed"] is False and st["writes"] == "none"
    assert "commanded" not in st and st["would_command"] == "ON"
    assert [h["why"] for h in st["history"]] == ["would_switch", "would_switch", "would_switch"]
    assert r.sent == []


def test_anti_flap_holds_off_but_never_on() -> None:
    r = Relay(min_switch_interval_s=300)
    r.step(0, ON)
    r.step(10, ON)
    # Switch away from the safe state too soon: held ON.
    assert r.step(100, OFF) == []
    assert r.status["reason"] == "anti_flap" and r.status["target"] == "ON"
    assert r.step(300, OFF) == [OFF]
    r.step(310, OFF)
    # Back to ON (the safe state) at once, however soon.
    assert r.step(320, ON) == [ON]


def test_rate_limit_caps_switches_to_off_and_alarms() -> None:
    r = Relay(min_switch_interval_s=0, max_switches_per_hour=2)
    r.step(0, ON)
    r.step(10, OFF)  # switch 1
    r.step(20, ON)  # switch 2 (towards the safe state: always allowed)
    assert r.step(30, OFF) == []  # a third switch within the hour: refused, stays ON
    assert r.status["reason"] == "rate_limited" and r.state is ON
    assert ALARM_RATE_LIMITED in r.status["alarms"]
    assert r.step(3611, OFF) == [OFF]  # the hour has passed
    assert ALARM_RATE_LIMITED not in r.status["alarms"]


def test_unknown_demand_holds_then_fails_safe_on_after_30_min() -> None:
    r = Relay()
    r.step(0, OFF)
    assert r.state is OFF
    assert r.step(60, None) == []  # unknown: hold, never "no demand"
    assert r.status["reason"] == "hold_unknown" and r.status["target"] == "OFF"
    assert r.step(900, None) == [OFF]  # the keep-alive re-sends the held state, not a switch
    assert r.step(1700, None) == []
    assert r.state is OFF and ALARM_DECISION_UNKNOWN not in r.status["alarms"]
    assert r.step(60 + 1800, None) == [ON]  # fail state applied, past the anti-flap
    assert r.status["reason"] == "fail_safe" and ALARM_DECISION_UNKNOWN in r.status["alarms"]
    r.step(60 + 1815, OFF)  # known again, but a switch away from ON waits the guard
    assert r.state is ON and r.status["reason"] == "anti_flap"
    assert ALARM_DECISION_UNKNOWN not in r.status["alarms"]


def test_unknown_at_start_waits_then_fails_safe() -> None:
    r = Relay()
    assert r.step(0, None) == []
    assert r.status["reason"] == "waiting" and r.status["target"] is None
    assert r.step(1800, None) == [ON]


def test_fail_state_off_is_respected_and_then_off_is_the_unguarded_direction() -> None:
    r = Relay(fail_state=OFF, min_switch_interval_s=300)
    r.step(0, OFF)
    assert r.step(10, ON) == []  # away from OFF, the configured safe state: held after the start
    assert r.step(300, ON) == [ON]
    assert r.step(310, OFF) == [OFF]  # towards OFF: not held
    assert r.step(320, None) == []
    r.step(320 + 1800, None)  # fail state OFF == commanded: no switch (keep-alive only)
    assert r.state is OFF and r.status["reason"] == "fail_safe"
    assert r.status["switches_last_hour"] == 2


def test_readback_retries_then_alarms_when_the_relay_does_not_follow() -> None:
    r = Relay(follows=False, confirm_timeout_s=60, retries=1)
    assert r.step(0, ON) == [ON]
    assert r.step(30, ON) == []
    assert r.status["pending"]["attempts"] == 1
    assert r.step(60, ON) == [ON]  # retry
    assert r.step(120, ON) == []
    assert r.status["last_result"] == "not_following"
    assert ALARM_NOT_FOLLOWING in r.status["alarms"]
    # The reported state is never replaced by the commanded one.
    assert r.status["reported"] == "OFF" and r.status["commanded"] == "ON"


def test_readback_needs_a_report_after_the_command() -> None:
    r = Relay(follows=False, confirm_timeout_s=60, retries=0)
    r.state, r.seen_at = ON, 0.0  # already ON, reported before the command
    r.step(10, ON)
    assert r.status["pending"] is not None  # an old report is no confirmation
    r.seen_at = 20.0  # the relay answers the read
    r.step(25, ON)
    assert r.status["last_result"] == "confirmed"


def test_keepalive_every_15_min_and_resend_on_request_and_on_source_back() -> None:
    r = Relay()
    r.step(0, ON)
    r.step(10, ON)
    assert r.step(899, ON) == []
    assert r.step(900, ON) == [ON]  # keep-alive, not a switch
    assert r.status["switches_last_hour"] == 1  # only the first OFF -> ON
    r.step(910, ON)
    r.driver.request_resend()  # broker reconnection
    assert r.step(920, ON) == [ON]
    r.step(930, ON)
    r.source_online = False
    assert r.step(940, ON) == []
    assert ALARM_SOURCE_OFFLINE in r.status["alarms"]
    r.source_online = True
    assert r.step(950, ON) == [ON]  # Zigbee2MQTT back online
    assert ALARM_SOURCE_OFFLINE not in r.status["alarms"]


def test_nothing_sent_when_the_relay_cannot_be_reached_then_sent_when_it_can() -> None:
    r = Relay()
    r.connected = False
    assert r.step(0, ON) == []
    assert ALARM_CANNOT_SEND in r.status["alarms"]
    r.connected = True
    r.available = False
    assert r.step(15, ON) == []
    r.available = True
    assert r.step(30, ON) == [ON]
    assert ALARM_CANNOT_SEND not in r.status["alarms"]


def test_external_change_alarm_and_restore_by_keepalive() -> None:
    r = Relay()
    r.step(0, ON)
    r.step(10, ON)
    r.state, r.seen_at = OFF, 20.0  # someone else switched it (CH button, other writer)
    r.step(30, ON)
    assert ALARM_EXTERNAL_CHANGE in r.status["alarms"]
    assert r.step(900, ON) == [ON]  # keep-alive puts the commanded state back
    r.step(915, ON)
    assert ALARM_EXTERNAL_CHANGE not in r.status["alarms"]  # cleared by a confirmed command


def test_condition_alarms() -> None:
    r = Relay(armed=False)
    r.state = OFF
    r.step(0, ON, baseline=ON)
    r.step(1799, ON, baseline=ON)
    assert ALARM_OFF_WITH_DEMAND not in r.status["alarms"]
    r.step(1800, ON, baseline=ON)
    assert ALARM_OFF_WITH_DEMAND in r.status["alarms"]
    r.state = ON
    r.step(1900, OFF, baseline=OFF)
    assert ALARM_OFF_WITH_DEMAND not in r.status["alarms"]
    r.step(1900 + 7200, OFF, baseline=OFF)
    assert ALARM_ON_WITHOUT_DEMAND in r.status["alarms"]
    r.available = False
    r.step(9200, OFF)
    r.step(9800, OFF)
    assert ALARM_RELAY_UNAVAILABLE in r.status["alarms"]


def test_restart_never_lets_off_through_sooner_than_the_minimal_delay() -> None:
    r = Relay(min_switch_interval_s=300)
    r.state = ON  # the relay was ON before the coordinator (re)started
    assert r.step(0, OFF) == [ON]  # held at its reported state, which is re-asserted
    assert r.status["reason"] == "anti_flap"
    r.step(10, OFF)
    assert r.state is ON
    assert r.step(300, OFF) == [OFF]


def test_state_never_reported_is_its_own_alarm_not_unavailability() -> None:
    r = Relay(armed=False)
    r.state = None
    r.step(0, None)
    r.step(600, None)
    assert ALARM_RELAY_STATE_UNKNOWN in r.status["alarms"]
    assert ALARM_RELAY_UNAVAILABLE not in r.status["alarms"]
    r.state = OFF
    r.step(615, None)
    assert ALARM_RELAY_STATE_UNKNOWN not in r.status["alarms"]


def test_settings_validation_and_fail_state_parsing() -> None:
    assert parse_fail_state(None) is True
    assert parse_fail_state("on") is True and parse_fail_state("OFF") is False
    with pytest.raises(ValueError):
        parse_fail_state("standby")
    with pytest.raises(ValueError):
        DriveSettings(max_switches_per_hour=0)
    with pytest.raises(ValueError):
        DriveSettings(min_switch_interval_s=-1)
    assert DriveSettings().as_dict()["fail_state"] == "ON"


def test_relay_drive_module_has_no_transport() -> None:
    tree = ast.parse(Path(rd.__file__).read_text(encoding="utf-8"))
    imported = {n.module or "" for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)} | {
        a.name for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names
    }
    assert not any("mqtt" in m or "bridge_daemon" in m or "paho" in m for m in imported)
