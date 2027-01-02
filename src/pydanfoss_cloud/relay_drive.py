"""Boiler relay **drive** stage (stage C/E of the relay design): the decision to command a relay.

``ha-danfoss-ally`` ``docs/archive/relay-zigbee.md`` §4.4, §5.2–§5.4, §7. **Closed by default**: the
coordinator builds a :class:`RelayDriver` for every relay read on Zigbee2MQTT, but a driver is
*armed* only when the global ``relay_drive`` switch is on **and** the relay's own ``drive`` flag
is set. An unarmed driver computes what it would command (``would_command``) and never returns a
command. This module has no transport: it returns the states to send, and the coordinator alone
publishes them (``RoomCoordinator._publish_relay_command``).

Installation facts it relies on (owner's answers, design §5.1 and §8): the boiler input is wired
on the relay's NC contact; relay **OFF** (or unpowered) = the circuit's regulation in **standby**
(frost protection still active); relay **ON** = the circuit runs on the boiler's own programme and
regulation. Hence the safe state is ON (``fail_state``, design §5.2), and a switch *towards* the
safe state is never delayed.

Guards, per relay:

- **wanted state**: the ``drive`` rule of the shadow (room threshold + hysteresis, design §4.3);
- **fail-safe**: when the decision has been unknown (stale or missing heads, Zigbee2MQTT offline,
  rooms missing) for ``fail_delay_s`` (30 min, design §5.4 alarm 7), the target becomes
  ``fail_state``; before that the last commanded state is held (unknown is never "no demand");
- **anti-flap**: a switch *away* from ``fail_state`` waits ``min_switch_interval_s`` after the
  previous switch, and is refused (alarm ``rate_limited``) once ``max_switches_per_hour`` switches
  happened in the last hour; a switch towards ``fail_state`` is never held back;
- **read-back**: after each command the relay must report the commanded state (a state message
  received after the command) within ``confirm_timeout_s``; otherwise it is re-sent up to
  ``retries`` times, then alarm ``not_following``. Nothing is shown that the relay did not report;
- **keep-alive**: the commanded state is re-sent every ``keepalive_s`` (15 min, design §5.3), at
  the first evaluation, after a broker reconnection and when Zigbee2MQTT comes back ``online``;
- **two writers**: a reported change the coordinator did not command raises ``external_change``
  (design §5.4 alarm 8). The keep-alive then restores the commanded state.

What software cannot do: without a broker, or with Zigbee2MQTT down, nothing can be commanded. The
relay then keeps its last state (accepted by the owner, design §8 answer 4; to measure on the
bench). A relay that loses mains falls to OFF, i.e. standby.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

# Reasons for the current target (``status()["reason"]``).
REASON_DEMAND = "demand"
REASON_FAIL_SAFE = "fail_safe"
REASON_HOLD_UNKNOWN = "hold_unknown"
REASON_WAITING = "waiting"
REASON_ANTI_FLAP = "anti_flap"
REASON_RATE_LIMITED = "rate_limited"

# Alarm names (``status()["alarms"]``), numbered as in the design §5.4.
ALARM_RELAY_UNAVAILABLE = "relay_unavailable"  # 1 (not listed, or offline)
# Listed and online but no state known (never reported since the start: see ``retain``).
ALARM_RELAY_STATE_UNKNOWN = "relay_state_unknown"
ALARM_NOT_FOLLOWING = "not_following"  # 2
ALARM_OFF_WITH_DEMAND = "off_with_demand"  # 3
ALARM_ON_WITHOUT_DEMAND = "on_without_demand"  # 4
ALARM_RATE_LIMITED = "rate_limited"  # 5
ALARM_DECISION_UNKNOWN = "decision_unknown"  # 7 (fail state applied)
ALARM_EXTERNAL_CHANGE = "external_change"  # 8
ALARM_SOURCE_OFFLINE = "source_offline"
ALARM_CANNOT_SEND = "cannot_send"

MAX_HISTORY = 10


@dataclass(frozen=True)
class DriveSettings:
    """Guards of the drive stage (seconds). Defaults: the design's values, §4.3, §5.3, §5.4."""

    fail_state: bool = True  # ON: the circuit runs on the boiler's own regulation (§5.2, §8)
    fail_delay_s: float = 1800.0
    min_switch_interval_s: float = 300.0
    max_switches_per_hour: int = 4
    confirm_timeout_s: float = 60.0
    retries: int = 1
    keepalive_s: float = 900.0
    unavailable_alarm_s: float = 600.0
    off_with_demand_alarm_s: float = 1800.0
    on_without_demand_alarm_s: float = 7200.0
    external_alarm_hold_s: float = 3600.0

    def __post_init__(self) -> None:
        for name in (
            "fail_delay_s",
            "min_switch_interval_s",
            "confirm_timeout_s",
            "keepalive_s",
            "unavailable_alarm_s",
            "off_with_demand_alarm_s",
            "on_without_demand_alarm_s",
            "external_alarm_hold_s",
        ):
            if getattr(self, name) < 0:
                raise ValueError(f"relay drive: {name} must be >= 0")
        if self.max_switches_per_hour < 1:
            raise ValueError("relay drive: max_switches_per_hour must be >= 1")
        if self.retries < 0:
            raise ValueError("relay drive: retries must be >= 0")
        if self.confirm_timeout_s <= 0 or self.keepalive_s <= 0:
            raise ValueError("relay drive: confirm_timeout_s and keepalive_s must be > 0")

    def as_dict(self) -> dict[str, Any]:
        return {
            "fail_state": _on_off(self.fail_state),
            "fail_delay_s": self.fail_delay_s,
            "min_switch_interval_s": self.min_switch_interval_s,
            "max_switches_per_hour": self.max_switches_per_hour,
            "confirm_timeout_s": self.confirm_timeout_s,
            "retries": self.retries,
            "keepalive_s": self.keepalive_s,
        }


def parse_fail_state(raw: Any) -> bool:
    """``"ON"`` / ``"OFF"`` (or a boolean) -> bool. Default ON. Raises ``ValueError``."""
    if raw in (None, ""):
        return True
    if isinstance(raw, bool):
        return raw
    text = str(raw).strip().upper()
    if text == "ON":
        return True
    if text == "OFF":
        return False
    raise ValueError("relay_drive_fail_state must be ON or OFF")


def _on_off(value: bool | None) -> str | None:
    return None if value is None else ("ON" if value else "OFF")


@dataclass
class _Pending:
    target: bool
    sent_at: float
    attempts: int


class RelayDriver:
    """The drive decision for one relay. Pure: ``step`` returns the states to send (none unarmed).

    Call ``step`` at every coordinator tick with the current inputs. ``request_resend`` after a
    broker reconnection. Not thread-safe: the coordinator calls it from its tick only.
    """

    def __init__(self, *, armed: bool, settings: DriveSettings | None = None) -> None:
        self.armed = armed
        self.settings = settings or DriveSettings()
        self._commanded: bool | None = None
        self._last_switch_at: float | None = None
        self._started_at: float | None = None
        self._switch_times: list[float] = []
        self._pending: _Pending | None = None
        self._last_send_at: float | None = None
        self._resend = True  # the first evaluation sends the state (start, design §5.3)
        self._unknown_since: float | None = None
        self._last_reported: bool | None = None
        self._last_source_online: bool | None = None
        self._alarms: dict[str, float] = {}
        self._unavailable_since: float | None = None
        self._state_unknown_since: float | None = None
        self._off_demand_since: float | None = None
        self._on_idle_since: float | None = None
        self._history: list[dict[str, Any]] = []
        self._last_result: str | None = None
        self._status: dict[str, Any] = {}

    def request_resend(self) -> None:
        """Re-send the commanded state at the next step (broker reconnection, design §5.3)."""
        self._resend = True

    # --- one evaluation -------------------------------------------------------------------------

    def step(
        self,
        now: float,
        *,
        wanted: bool | None,
        baseline: bool | None,
        reported: bool | None,
        present: bool,
        available: bool | None,
        source_online: bool | None,
        connected: bool | None,
        relay_seen_at: float | None,
        wall_ts: float | None = None,
    ) -> list[bool]:
        """Advance the decision; return the states to publish now (empty when unarmed).

        ``wanted``: the drive rule's output (None: unknown). ``baseline``: the raw demand (alarms
        3 and 4). ``reported``: the relay's own last report (None: unknown or offline).
        ``relay_seen_at``: monotonic time of its last state message (read-back).
        """
        s = self.settings
        commands: list[bool] = []

        # Zigbee2MQTT back online: the relay may have missed commands (design §5.3).
        if source_online is True and self._last_source_online is False:
            self._resend = True
        self._last_source_online = source_online

        # 1. Read-back of the last command.
        if self._pending is not None:
            p = self._pending
            if relay_seen_at is not None and relay_seen_at >= p.sent_at and reported == p.target:
                self._pending = None
                self._last_result = "confirmed"
                self._alarms.pop(ALARM_NOT_FOLLOWING, None)
                self._alarms.pop(ALARM_EXTERNAL_CHANGE, None)
            elif now - p.sent_at >= s.confirm_timeout_s:
                if p.attempts <= s.retries and self._can_send(
                    present, available, source_online, connected
                ):
                    p.attempts += 1
                    p.sent_at = now
                    self._last_send_at = now
                    commands.append(p.target)
                    self._record(now, wall_ts, p.target, "retry")
                elif p.attempts > s.retries:
                    self._pending = None
                    self._last_result = "not_following"
                    self._alarms.setdefault(ALARM_NOT_FOLLOWING, now)
                else:
                    self._alarms.setdefault(ALARM_CANNOT_SEND, now)

        # 2. A reported change nobody here commanded (alarm 8).
        if reported is not None:
            if (
                self._last_reported is not None
                and reported != self._last_reported
                and reported != self._commanded
                and (self._pending is None or reported != self._pending.target)
            ):
                self._alarms[ALARM_EXTERNAL_CHANGE] = now
            self._last_reported = reported
        since = self._alarms.get(ALARM_EXTERNAL_CHANGE)
        if since is not None and now - since >= s.external_alarm_hold_s:
            self._alarms.pop(ALARM_EXTERNAL_CHANGE, None)

        # 3. Target: the rule, or hold, or the fail-safe state.
        target: bool | None
        if wanted is not None:
            target, reason = wanted, REASON_DEMAND
            self._unknown_since = None
            self._alarms.pop(ALARM_DECISION_UNKNOWN, None)
        else:
            if self._unknown_since is None:
                self._unknown_since = now
            if now - self._unknown_since >= s.fail_delay_s:
                target, reason = s.fail_state, REASON_FAIL_SAFE
                self._alarms.setdefault(ALARM_DECISION_UNKNOWN, now)
            elif self._commanded is not None:
                target, reason = self._commanded, REASON_HOLD_UNKNOWN
            else:
                target, reason = None, REASON_WAITING

        # 4. Anti-flap: only a switch away from the safe state waits. Before the first command
        # (after a start) the relay's reported state is the reference, and the start counts as the
        # last switch: a restart never lets an OFF through sooner than ``min_switch_interval_s``.
        if self._started_at is None:
            self._started_at = now
        self._switch_times = [t for t in self._switch_times if now - t < 3600.0]
        current = self._commanded if self._commanded is not None else reported
        last_switch = self._last_switch_at if self._last_switch_at is not None else self._started_at
        if (
            target is not None
            and current is not None
            and target != current
            and target != s.fail_state
        ):
            if now - last_switch < s.min_switch_interval_s:
                target, reason = current, REASON_ANTI_FLAP
            elif len(self._switch_times) >= s.max_switches_per_hour:
                target, reason = current, REASON_RATE_LIMITED
                self._alarms.setdefault(ALARM_RATE_LIMITED, now)
        if reason != REASON_RATE_LIMITED and len(self._switch_times) < s.max_switches_per_hour:
            self._alarms.pop(ALARM_RATE_LIMITED, None)

        # 5. Send (armed) or record what would be sent (unarmed).
        if target is not None:
            switching = target != self._commanded
            keepalive = (
                self._pending is None
                and self._last_send_at is not None
                and now - self._last_send_at >= s.keepalive_s
            )
            if switching or self._resend or keepalive:
                why = "switch" if switching else ("resend" if self._resend else "keepalive")
                if not self.armed:
                    if switching:
                        self._switch(now, target, reported)
                        self._record(now, wall_ts, target, "would_" + why)
                    self._resend = False
                    self._last_send_at = now
                elif self._can_send(present, available, source_online, connected):
                    if switching:
                        self._switch(now, target, reported)
                    self._pending = _Pending(target=target, sent_at=now, attempts=1)
                    self._last_send_at = now
                    self._resend = False
                    self._alarms.pop(ALARM_CANNOT_SEND, None)
                    commands.append(target)
                    self._record(now, wall_ts, target, why)
                else:
                    # Nothing can reach the relay now: try again as soon as it can.
                    self._resend = True
                    self._alarms.setdefault(ALARM_CANNOT_SEND, now)

        # 6. Condition alarms.
        self._timer_alarm(
            "_unavailable_since",
            ALARM_RELAY_UNAVAILABLE,
            not present or available is False,
            now,
            s.unavailable_alarm_s,
        )
        self._timer_alarm(
            "_state_unknown_since",
            ALARM_RELAY_STATE_UNKNOWN,
            present and available is not False and reported is None,
            now,
            s.unavailable_alarm_s,
        )
        self._timer_alarm(
            "_off_demand_since",
            ALARM_OFF_WITH_DEMAND,
            baseline is True and reported is False,
            now,
            s.off_with_demand_alarm_s,
        )
        self._timer_alarm(
            "_on_idle_since",
            ALARM_ON_WITHOUT_DEMAND,
            baseline is False and reported is True,
            now,
            s.on_without_demand_alarm_s,
        )
        if source_online is False:
            self._alarms.setdefault(ALARM_SOURCE_OFFLINE, now)
        else:
            self._alarms.pop(ALARM_SOURCE_OFFLINE, None)
        if self.armed is False:
            self._alarms.pop(ALARM_CANNOT_SEND, None)

        self._status = {
            "armed": self.armed,
            "writes": "relay" if self.armed else "none",
            "wanted": _on_off(wanted),
            "target": _on_off(target),
            "reason": reason,
            # What the coordinator last sent (armed) or would have sent (unarmed): never shown as
            # the relay's state, which is ``reported`` only.
            "commanded" if self.armed else "would_command": _on_off(self._commanded),
            "reported": _on_off(reported),
            "pending": (
                None
                if self._pending is None
                else {
                    "target": _on_off(self._pending.target),
                    "attempts": self._pending.attempts,
                    "age_s": round(now - self._pending.sent_at),
                }
            ),
            "last_result": self._last_result,
            "unknown_for_s": (
                None if self._unknown_since is None else round(now - self._unknown_since)
            ),
            "switches_last_hour": len(self._switch_times),
            "alarms": sorted(self._alarms),
            "history": list(self._history),
            "settings": s.as_dict(),
        }
        return commands if self.armed else []

    # --- helpers --------------------------------------------------------------------------------

    @staticmethod
    def _can_send(
        present: bool, available: bool | None, source_online: bool | None, connected: bool | None
    ) -> bool:
        return (
            present
            and available is not False
            and source_online is not False
            and connected is not False
        )

    def _switch(self, now: float, target: bool, reported: bool | None) -> None:
        """Record a change of the commanded state. The first command after a start counts as a
        switch when it changes the relay's reported state (it is one for the circuit)."""
        if self._commanded is not None or (reported is not None and reported != target):
            self._last_switch_at = now
            self._switch_times.append(now)
        self._commanded = target

    def _record(self, now: float, wall_ts: float | None, target: bool, why: str) -> None:
        self._history.append(
            {"ts": None if wall_ts is None else int(wall_ts), "state": _on_off(target), "why": why}
        )
        del self._history[:-MAX_HISTORY]

    def _timer_alarm(
        self, attr: str, alarm: str, condition: bool, now: float, after: float
    ) -> None:
        since = getattr(self, attr)
        if not condition:
            setattr(self, attr, None)
            self._alarms.pop(alarm, None)
            return
        if since is None:
            setattr(self, attr, now)
            since = now
        if now - since >= after:
            self._alarms.setdefault(alarm, now)

    def status(self) -> dict[str, Any]:
        """The last step's status (JSON-ready), for ``<base>/bridge/relays``."""
        return dict(self._status)

    @property
    def commanded(self) -> bool | None:
        return self._commanded
