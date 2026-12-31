"""Decode the DP 199 cloud-MQTT push (the head's raw Zigbee frame) into read state.

DP 199 (``gw_from_device``) is the upstream half of the gateway's Zigbee tunnel: the head's raw ZCL
frame. The local LAN tunnel reads exactly these bytes (``local/tunnel.py``), and the cloud receives
them too — ~63 % of the cloud-MQTT traffic is DP 199 (``docs/cloud-mqtt-interface.md`` §7). Decoding
it lets tunnel-grade reads (programming mode ``0x0025``, setpoint source, adaptation, the ``0x40xx``
manufacturer attributes, window state) come from the cloud push, without the LAN tunnel.

This module REUSES the existing tunnel decoder (``decode_frame``, ``decode_attributes``,
``decode_report_attributes``, ``name_attributes`` and its attribute tables) — it does not
reimplement ZCL parsing — and the cloud fault table (``decode.decode_fault``). It only adds the
cloud-side glue: pick the naming table by ``(cluster, manufacturer)``, scale the few spontaneous
attributes the tunnel survey never reads (local temperature, battery, software error), and project
the decoded attributes onto a :class:`~pydanfoss_cloud.decode.DanfossDevice` read state.

Honesty rules (``docs/mqtt-routing-target.md`` §4):

- A decoded attribute is surfaced only where its meaning/scale is established. An attribute with no
  known name is kept raw under ``raw`` (hex-keyed), exactly as the tunnel survey leaves unknowns.
- No optimistic state: the overlay fills a read value only when a push actually carried it, and a
  push is opportunistic (DP 199 carries an attribute only when something reads it on the LAN), so
  this SUPPLEMENTS the tunnel/HTTP reads, it does not replace them.

Beside the raw frame, a head also pushes some of its DPs already decoded. Those that follow its
heating are read here too (:func:`decode_pushed_dps`): the heating state (DP 3), the heat demand
(DP 162), the valve opening (DP 170) and the measured temperature (DP 169). So are the readings of a
room sensor (:func:`decode_pushed_sensor_dps`). The device list returns them minutes late.
"""

from __future__ import annotations

import base64
import dataclasses
import math
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any

from .const import SETPOINT_MAX, SETPOINT_MIN
from .decode import _MODE_ACTIVE_KEY, DanfossDevice, decode_fault, external_temperature_fed
from .local import tunnel

# ZCL clusters seen in DP 199 (docs/cloud-mqtt-interface.md §7).
CLUSTER_THERMOSTAT = tunnel.CLUSTER_THERMOSTAT  # 0x0201
CLUSTER_POWER = 0x0001
CLUSTER_DIAGNOSTICS = 0x0B05

# ZCL general command ids handled here.
CMD_READ_ATTRIBUTES_RESPONSE = 0x01
CMD_REPORT_ATTRIBUTES = 0x0A

# Spontaneous Report-Attributes attributes the tunnel survey never asks for, so they are absent from
# its tables (``ATTRS_STD`` / ``ATTRS_DANFOSS_*``). (attribute id, decoded name); scaled below.
_LOCAL_TEMPERATURE = (0x0000, "local_temperature")  # thermostat, int16 hundredths of °C
_BATTERY = (0x0021, "battery")  # power cluster, uint8 in HALF percent (126 -> 63 %)
_LOAD_ESTIMATE = (0x404A, "load_estimate")  # thermostat mfr, int16 (DP 108)
_LOAD_ROOM_MEAN = (0x4040, "load_room_mean")  # thermostat mfr, int16 (DP 107)
_SW_ERROR = (0x4000, "sw_error_code")  # diagnostics mfr, bitmap16 (DP 184 / 45)

# Decoded names that carry a hundredths-of-°C scale and are NOT already scaled by
# ``tunnel.name_attributes`` (which scales current/min/max_setpoint but not local_temperature).
_HUNDREDTHS_EXTRA = frozenset({"local_temperature"})


def _naming_table(cluster: int, manufacturer: int | None) -> list[tuple[int, str]]:
    """The (attribute id, name) table for a frame's ``(cluster, manufacturer)``.

    Built from the tunnel's own survey tables plus the spontaneous-report attributes above. An
    empty list means nothing is named for that cluster: every attribute then falls through to
    ``raw``.
    """
    mfr = manufacturer == tunnel.MANUFACTURER
    if cluster == CLUSTER_THERMOSTAT and manufacturer is None:
        return [_LOCAL_TEMPERATURE, *tunnel.ATTRS_STD]
    if cluster == CLUSTER_THERMOSTAT and mfr:
        return [*tunnel.ATTRS_DANFOSS_A, *tunnel.ATTRS_DANFOSS_B, _LOAD_ESTIMATE, _LOAD_ROOM_MEAN]
    if cluster == CLUSTER_POWER and manufacturer is None:
        return [_BATTERY]
    if cluster == CLUSTER_DIAGNOSTICS and mfr:
        return [_SW_ERROR]
    return []


@dataclass(frozen=True)
class Dp199Decode:
    """One decoded DP 199 frame.

    ``attributes`` holds the named, established-scale values; ``faults`` the decoded software-error
    list (when the frame is a diagnostics report); ``raw`` the attributes whose id has no known name
    (hex-keyed), kept so nothing is silently dropped.
    """

    cluster: int
    command: int
    manufacturer: int | None
    attributes: dict[str, Any] = field(default_factory=dict)
    faults: list[dict[str, Any]] = field(default_factory=list)
    raw: dict[str, int | None] = field(default_factory=dict)


def _to_bytes(raw: bytes | bytearray | str) -> bytes | None:
    """Normalise a DP 199 value to bytes. The channel carries it base64-encoded (like the tunnel's
    ``dps["199"]``), so a string is decoded as base64. Returns None if it cannot be decoded."""
    if isinstance(raw, (bytes, bytearray)):
        return bytes(raw)
    if isinstance(raw, str):
        try:
            return base64.b64decode(raw, validate=True)
        except (ValueError, TypeError):
            return None
    return None


def decode_dp199(raw: bytes | bytearray | str) -> Dp199Decode | None:
    """Decode a DP 199 payload (raw bytes, or the channel's base64 string) into named read values.

    Returns None when the bytes are not a recognised DP 199 ZCL frame, or when the frame is neither
    a Read Attributes Response (0x01) nor a Report Attributes (0x0A) — e.g. the poll-control
    check-in, which carries no attribute to read.
    """
    data = _to_bytes(raw)
    if data is None:
        return None
    frame = tunnel.decode_frame(data)
    if frame is None or frame["specific"]:
        return None
    cluster: int = frame["cluster"]
    command: int = frame["command"]
    manufacturer: int | None = frame["manufacturer"]
    payload: bytes = frame["payload"]

    if command == CMD_READ_ATTRIBUTES_RESPONSE:
        values = tunnel.decode_attributes(payload)
    elif command == CMD_REPORT_ATTRIBUTES:
        values = tunnel.decode_report_attributes(payload)
    else:
        return None

    table = _naming_table(cluster, manufacturer)
    named = tunnel.name_attributes(values, table)
    # Scale the extras the tunnel's name table does not scale on its own.
    for key in _HUNDREDTHS_EXTRA:
        if isinstance(named.get(key), (int, float)):
            named[key] = named[key] / 100
    if isinstance(named.get("battery"), (int, float)):
        named["battery"] = named["battery"] / 2  # raw half-percent (§7: 126 -> 63)
    faults: list[dict[str, Any]] = []
    if "sw_error_code" in named:
        faults = decode_fault(named.pop("sw_error_code"))

    named_ids = {a for a, _ in table}
    raw_unknown = {f"0x{a:04x}": v for a, v in values.items() if a not in named_ids}

    return Dp199Decode(
        cluster=cluster,
        command=command,
        manufacturer=manufacturer,
        attributes=named,
        faults=faults,
        raw=raw_unknown,
    )


# Decoded attribute name -> DanfossDevice field. Only attributes with an established read-state home
# are merged onto the device; the rest stay in the overlay's ``local_attrs`` / diagnostics.
_DEVICE_FIELD = {
    "local_temperature": "temperature",
    "current_setpoint": "setpoint",
    "min_setpoint": "min_setpoint",
    "max_setpoint": "max_setpoint",
    "battery": "battery",
    "window_detection": "window_detection",
    "radiator_covered": "radiator_covered",
    "external_room_sensor": "external_temperature",
    "preheat_active": "preheating",
}
# Decoded attribute name -> the ``local_attrs`` key ``z2m_contract.encode_z2m_state`` already reads.
_LOCAL_ATTR = {
    "setpoint_source": "setpoint_source",
    "heat_available": "heat_available",
    "control_speed": "regulation_speed",
    "setpoint_offset": "setpoint_offset",
    "descale_day": "descale_day",
    "descale_time": "descale_time",
    "adaptation_state": "adaptation_run",
    "window_state": "window_state",
}


# Device fields read from the raw frame that the device list also returns -> its DP, and the largest
# gap that is only rounding (the frame carries hundredths of °C where the list keeps tenths). The
# operation mode, the faults and the ``local_attrs`` are not here: for those the head's own answer
# stays the reference until it says otherwise.
_POLLED_FIELD: dict[str, tuple[str, float]] = {
    "temperature": ("24", 0.1),
    "setpoint": ("171", 0.05),
    "min_setpoint": ("27", 0.05),
    "max_setpoint": ("18", 0.05),
    "battery": ("34", 1.0),
    "window_detection": ("116", 0.0),
    "radiator_covered": ("159", 0.0),
    "external_temperature": ("158", 0.0),
    "preheating": ("123", 0.0),
    "humidity": ("2", 0.1),  # room sensor only
}
# A room sensor returns these readings under other DP numbers.
_SENSOR_DP = {"temperature": "1", "battery": "4"}
# Readings a report carries in clear that follow the rule of the raw frame, not that of the heating
# DPs: kept past the delay as long as the list only rounds them.
_MEASURED = frozenset({"temperature", "humidity", "battery"})

# How long a pushed value wins over the device list. The list lags by minutes after a change,
# so a poll made just after the push still returns the previous value. Past this delay the list wins
# again: were a later push lost (link down), the head would otherwise show an old value for good.
PUSHED_DP_TTL_S = 900.0

_WORK_STATES = ("Heat", "NoHeat")
# DP 2 values a head's report may carry (the keys the active setpoint is derived from).
_MODES = frozenset(_MODE_ACTIVE_KEY)


def _reading(value: Any, low: float, high: float, scale: float) -> float | None:
    """``value / scale`` if it is a number within ``low``..``high`` (raw), else None."""
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        return None
    return value / scale if low <= value <= high else None


def decode_pushed_sensor_dps(dps: dict[str, Any]) -> dict[str, Any]:
    """The readings of a ROOM SENSOR's report as ``DanfossDevice`` fields (``{}`` if none).

    DP 1 temperature and DP 2 humidity (both in tenths), DP 4 battery (%). Only for a room sensor.
    """
    readings = {
        "temperature": _reading(dps.get("1"), -500, 1000, 10),
        "humidity": _reading(dps.get("2"), 0, 1000, 10),
        "battery": _reading(dps.get("4"), 0, 100, 1),
    }
    return {name: value for name, value in readings.items() if value is not None}


def decode_pushed_dps(dps: dict[str, Any]) -> dict[str, Any]:
    """The mode, heating and temperature DPs of a HEAD's report as ``DanfossDevice`` fields.

    DP 2 ``mode`` -> ``mode``, DP 3 ``work_state`` -> ``state``, DP 162 ``heat_supply_request`` ->
    ``heat_request``, DP 170 ``pi_heating_demand`` -> ``valve_opening`` (%), DP 171 -> ``setpoint``
    (the active one, hundredths of °C: a head reports it with its mode when its schedule moves on),
    DP 169 ``local_temperature`` -> ``temperature`` (hundredths of °C; DP 24 is the same reading in
    tenths and never comes without it), DP 158 -> ``external_temperature`` and DP 123 ->
    ``preheating``, which only qualify a ``Heat`` (``DanfossDevice.heating``).
    A value outside the official schema (an unknown enum, a number out of 0-100) is left out: the
    polled value then stands. Only for a head: the same DP numbers mean something else on a sensor
    or a relay.
    """
    out: dict[str, Any] = {}
    mode = dps.get("2")
    if isinstance(mode, str) and mode in _MODES:
        out["mode"] = mode
    if dps.get("3") in _WORK_STATES:
        out["state"] = dps["3"]
    if isinstance(dps.get("162"), bool):
        out["heat_request"] = dps["162"]
    valve = dps.get("170")
    if (
        isinstance(valve, (int, float))
        and not isinstance(valve, bool)
        and math.isfinite(valve)
        and 0 <= valve <= 100
    ):
        out["valve_opening"] = float(valve)
    setpoint = dps.get("171")
    if (
        isinstance(setpoint, (int, float))
        and not isinstance(setpoint, bool)
        and math.isfinite(setpoint)
        and SETPOINT_MIN <= setpoint / 100 <= SETPOINT_MAX
    ):
        out["setpoint"] = setpoint / 100
    if (external := external_temperature_fed(dps.get("158"))) is not None:
        out["external_temperature"] = external
    if isinstance(dps.get("123"), bool):
        out["preheating"] = dps["123"]
    temperature = _reading(dps.get("169"), -5000, 10000, 100)
    if temperature is not None:
        out["temperature"] = temperature
    return out


_PER_MODE = "setpoints:"


def _listed(dev: DanfossDevice, name: str) -> Any:
    if name.startswith(_PER_MODE):
        return dev.setpoints.get(name.removeprefix(_PER_MODE))
    return getattr(dev, name)


@dataclass
class HeadOverlay:
    """Per-head accumulation of the latest DP 199 pushes, dated.

    ``device_fields`` are merged onto the polled :class:`DanfossDevice` (``apply_to``);
    ``local_attrs`` feed ``encode_z2m_state(dev, local_attrs=...)``; ``attributes`` keeps the full
    named set for diagnostics; ``raw`` the unknowns; and ``updated`` the epoch of the last push
    merged. A push only overwrites the keys it actually carried (no optimistic state): quiet
    attributes keep their previous pushed value.

    ``read_at`` dates the ``device_fields`` that the device list also returns (``_POLLED_FIELD``),
    on the same monotonic clock as ``pushed``: past ``PUSHED_DP_TTL_S`` the list wins again.

    ``pushed`` holds the mode and heating DPs (``decode_pushed_dps``) and what was read back after a
    command (``merge_read_back``), each with its time on a monotonic clock: they win over the poll
    for ``PUSHED_DP_TTL_S`` only (``expire_pushed``).

    ``superseded`` goes with a read back: for each field, the values the late list may still return.
    Any other value in the list is newer than the read back, which is then dropped at once; so is
    it when the list returns the value read back, unless that value is also an old one.
    """

    device_fields: dict[str, Any] = field(default_factory=dict)
    local_attrs: dict[str, Any] = field(default_factory=dict)
    attributes: dict[str, Any] = field(default_factory=dict)
    raw: dict[str, int | None] = field(default_factory=dict)
    updated: float = 0.0
    pushed: dict[str, tuple[Any, float]] = field(default_factory=dict)
    read_at: dict[str, float] = field(default_factory=dict)
    superseded: dict[str, list[Any]] = field(default_factory=dict)

    def merge_pushed(self, fields: dict[str, Any], *, now: float) -> bool:
        """Keep the DPs of one report, dated ``now`` (monotonic). True if it had any."""
        for name, value in fields.items():
            self._put(name, value, now)
            if name in _MEASURED:
                del self.pushed[name]
                self.device_fields[name] = value
                self.read_at[name] = now
        return bool(fields)

    def _put(self, name: str, value: Any, now: float) -> None:
        self.device_fields.pop(name, None)  # an older value of the raw frame
        self.read_at.pop(name, None)
        self.superseded.pop(name, None)
        self.pushed[name] = (value, now)

    def merge_read_back(
        self,
        fields: dict[str, Any],
        *,
        polled: DanfossDevice,
        now: float,
        earlier: Iterable[Any] = (),
    ) -> None:
        """Keep fields just read for this head alone, after a command.

        A per-mode setpoint is named ``setpoints:<mode key>``. ``polled`` is the head as last read
        from the list, which may repeat for a while that value, the one published until now or an
        ``earlier`` command's: see ``superseded``.
        """
        for name, value in fields.items():
            late = [*self.superseded.get(name, []), _listed(polled, name), *earlier]
            if name in self.pushed:
                late.append(self.pushed[name][0])
            elif name in self.device_fields:
                late.append(self.device_fields[name])
            self._put(name, value, now)
            self.superseded[name] = late

    def heard_since(self, name: str, at: float) -> bool:
        """True if the head itself reported this field after ``at`` (monotonic)."""
        pushed = None if name in self.superseded else self.pushed.get(name)
        times = [self.read_at.get(name), pushed[1] if pushed is not None else None]
        return any(t is not None and t > at for t in times)

    def merge(self, decoded: Dp199Decode, *, now: float, at: float | None = None) -> bool:
        """Merge one decoded frame. Returns True if it carried any surfaced value (so the caller
        republishes), False for an empty/raw-only frame.

        ``now`` is the epoch kept in ``updated``; ``at`` the monotonic time of the push, from which
        its values expire (``expire_pushed``). Without ``at`` they do not expire.
        """
        changed = False
        for name, value in decoded.attributes.items():
            self.attributes[name] = value
            if name in _DEVICE_FIELD:
                key = _DEVICE_FIELD[name]
                if key == "external_temperature":
                    value = external_temperature_fed(value)
                elif key == "preheating":
                    value = bool(value)
                self.device_fields[key] = value
                self.pushed.pop(key, None)  # older, whether pushed or read back after a command
                self.superseded.pop(key, None)
                if at is None:
                    self.read_at.pop(key, None)
                elif key in _POLLED_FIELD:
                    self.read_at[key] = at
                changed = True
            if name in _LOCAL_ATTR:
                self.local_attrs[_LOCAL_ATTR[name]] = value
                changed = True
        if "programming_mode" in decoded.attributes:
            mode = decoded.attributes["programming_mode"]
            self.device_fields["schedule_active"] = bool(mode & 0x01)
            self.device_fields["preheat"] = bool(mode & 0x02)
            changed = True
        if decoded.faults or "sw_error_code" in decoded.attributes:
            # A diagnostics report with no bits set clears the faults (empty list), which is a real
            # read: an all-clear is as meaningful as an error.
            self.device_fields["faults"] = list(decoded.faults)
            self.attributes["faults"] = list(decoded.faults)
            changed = True
        if decoded.raw:
            self.raw.update(decoded.raw)
        if changed or decoded.raw:
            self.updated = now
        return changed

    def expire_pushed(self, *, now: float, polled: DanfossDevice | None = None) -> None:
        """Forget the values pushed more than ``PUSHED_DP_TTL_S`` before ``now``.

        To call when a new poll arrives, and only then: until something newer is read, the pushed
        value is still the last one known. ``polled`` is the head as just read from the device list:
        a value of the raw frame is forgotten only if the list returns that same DP with another
        value. One the list does not return, or returns rounded, is kept.
        """
        if polled is not None:
            for name, at in list(self.read_at.items()):
                if now - at > PUSHED_DP_TTL_S and self._differs(name, polled):
                    del self.read_at[name]
                    self.device_fields.pop(name, None)
            for name, late in list(self.superseded.items()):
                if name in self.pushed and _listed(polled, name) not in late:
                    del self.pushed[name], self.superseded[name]
        self.pushed = {
            name: (value, at)
            for name, (value, at) in self.pushed.items()
            if now - at <= PUSHED_DP_TTL_S
        }
        self.superseded = {n: late for n, late in self.superseded.items() if n in self.pushed}

    def _differs(self, name: str, polled: DanfossDevice) -> bool:
        dp, rounding = _POLLED_FIELD[name]
        if polled.is_sensor:
            dp = _SENSOR_DP.get(name, dp)
        value = getattr(polled, name)
        if value is None or polled.dps.get(dp) is None:
            return False
        kept = self.device_fields.get(name)
        if isinstance(value, bool) or isinstance(kept, bool) or kept is None:
            return bool(value != kept)
        return bool(abs(value - kept) >= rounding - 1e-6)

    def apply_to(self, dev: DanfossDevice) -> DanfossDevice:
        """A copy of ``dev`` with the overlay's device fields set (never mutates ``dev``)."""
        fields = dict(self.device_fields)
        setpoints: dict[str, float] = {}
        for name, (value, _) in self.pushed.items():
            if name.startswith(_PER_MODE):
                setpoints[name.removeprefix(_PER_MODE)] = value
            else:
                fields[name] = value
        if setpoints:
            fields["setpoints"] = {**dev.setpoints, **setpoints}
        if not fields:
            return dev
        return dataclasses.replace(dev, **fields)


__all__ = [
    "CLUSTER_DIAGNOSTICS",
    "CLUSTER_POWER",
    "CLUSTER_THERMOSTAT",
    "CMD_READ_ATTRIBUTES_RESPONSE",
    "CMD_REPORT_ATTRIBUTES",
    "Dp199Decode",
    "HeadOverlay",
    "PUSHED_DP_TTL_S",
    "decode_dp199",
    "decode_pushed_dps",
    "decode_pushed_sensor_dps",
]
