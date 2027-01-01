"""What the ``danfoss2mqtt`` bridge knows about its own reads (pure, no network, no MQTT).

- ``FleetMemory``: a device list that came back incomplete must not make the missing devices look
  removed from the account;
- ``ReadHealth``: how the last reads of the cloud went, published on ``bridge/cloud``.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

import requests

from .client import CloudAuthError, CloudError, LoginPostponedError
from .decode import DanfossDevice

CLOUD_TOPIC = "bridge/cloud"

# Without a successful read of a device, nor a push from it, for this long, its last values are no
# longer shown as current: it is published ``offline``.
STALE_AFTER_S = 1800.0
# ... and never before this many polls were missed, whatever the poll interval.
STALE_MIN_POLLS = 3
# At start, an incomplete list is read again this many times before the bridge goes on with it.
START_RETRIES = 2
# A home that suddenly lists no device at all is believed after this many reads in a row.
EMPTY_HOME_READS = 3

READ_STARTING = "starting"  # nothing read yet
READ_OK = "ok"
READ_DEGRADED = "degraded"  # the last read failed or was incomplete, the values are recent enough
READ_STALE = "stale"  # no successful read for ``stale_after_s``

# Why the last read failed (``reason`` of ``bridge/cloud``).
REASON_CLOUD = "cloud"  # server error, flood limit, bad answer
REASON_NETWORK = "network"
REASON_LOGIN = "login_refused"


def failure_reason(err: BaseException) -> str | None:
    """The reason to publish for a failed read; None for an error that is neither the cloud's nor
    the network's (a bug, most likely)."""
    if isinstance(err, LoginPostponedError) and err.__cause__ is not None:
        err = err.__cause__
    if isinstance(err, CloudAuthError):
        return REASON_LOGIN
    # Both of requests' errors are also ``OSError``, but the server did answer.
    answered = (requests.HTTPError, requests.exceptions.InvalidJSONError, json.JSONDecodeError)
    if isinstance(err, (CloudError, *answered)):
        return REASON_CLOUD
    return REASON_NETWORK if isinstance(err, OSError) else None


def stale_after(poll_interval: float) -> float:
    """Age past which an unread device is no longer shown as current, for this poll interval."""
    return max(STALE_AFTER_S, STALE_MIN_POLLS * float(poll_interval))


@dataclass
class FleetMemory:
    """The devices of the last lists, to complete an incomplete one.

    A device absent from a list is gone from the account only if its home answered with other
    devices. Otherwise its last reading is kept in the fleet (``merge`` names it), and it is for the
    caller to stop showing it as current once it gets old.
    """

    _devices: dict[str, DanfossDevice] = field(default_factory=dict)
    _homes: dict[str, str] = field(default_factory=dict)
    _empty_reads: dict[str, int] = field(default_factory=dict)

    def merge(
        self,
        devices: Iterable[DanfossDevice],
        *,
        complete: bool,
        device_home: dict[str, str] | None,
    ) -> tuple[list[DanfossDevice], dict[str, str], frozenset[str]]:
        """``(fleet, home of each device, ids kept from an earlier list)``.

        ``complete`` is ``CloudClient.device_list_complete``: False when a home gave no list.
        """
        fleet = list(devices)
        homes = {k: v for k, v in (device_home or {}).items() if v}
        listed = {d.id for d in fleet}
        answered = {homes[i] for i in listed if i in homes}
        missing_homes = {
            self._homes[i] for i in self._devices if i not in listed and i in self._homes
        } - answered
        self._empty_reads = {
            gid: self._empty_reads.get(gid, 0) + (1 if complete else 0) for gid in missing_homes
        }
        kept: set[str] = set()
        for dev_id, dev in self._devices.items():
            if dev_id in listed:
                continue
            gid = self._homes.get(dev_id)
            if gid is None:
                keep = not complete
            else:
                keep = gid in missing_homes and self._empty_reads[gid] < EMPTY_HOME_READS
            if keep:
                kept.add(dev_id)
                fleet.append(dev)
                if gid is not None:
                    homes[dev_id] = gid
        self._devices = {d.id: d for d in fleet}
        self._homes = {i: homes[i] for i in self._devices if i in homes}
        return fleet, homes, frozenset(kept)


@dataclass
class ReadHealth:
    """Outcome of the polls. Times are given twice: monotonic (ages) and epoch (published)."""

    stale_after_s: float
    started: float
    last_ok: float | None = None
    last_ok_at: int | None = None
    failures: int = 0
    reason: str | None = None  # of the last failure, None once a read worked
    kept: int = 0
    complete: bool = True

    def succeeded(self, *, now: float, at: float, kept: int = 0, complete: bool = True) -> None:
        self.last_ok = now
        self.last_ok_at = int(at)
        self.failures = 0
        self.reason = None
        self.kept = kept
        self.complete = complete

    def failed(self, reason: str = REASON_CLOUD) -> None:
        self.failures += 1
        self.reason = reason

    def state(self, now: float) -> str:
        if now - (self.started if self.last_ok is None else self.last_ok) > self.stale_after_s:
            return READ_STALE
        if self.last_ok is None:
            return READ_STARTING
        return READ_DEGRADED if self.failures or self.kept or not self.complete else READ_OK

    def payload(self, now: float, push: dict[str, Any]) -> dict[str, Any]:
        """The ``bridge/cloud`` document. Counts, times and states only: no id, no error text."""
        return {
            "schema": 1,
            "reason": self.reason,
            "read": {
                "state": self.state(now),
                "last_success": self.last_ok_at,
                "failures": self.failures,
                "devices_kept": self.kept,
                "stale_after_s": int(self.stale_after_s),
            },
            "push": push,
        }


__all__ = [
    "CLOUD_TOPIC",
    "EMPTY_HOME_READS",
    "READ_DEGRADED",
    "READ_OK",
    "READ_STALE",
    "READ_STARTING",
    "REASON_CLOUD",
    "REASON_LOGIN",
    "REASON_NETWORK",
    "STALE_AFTER_S",
    "START_RETRIES",
    "FleetMemory",
    "ReadHealth",
    "failure_reason",
    "stale_after",
]
