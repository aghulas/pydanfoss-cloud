"""Danfoss Icon / Icon2 floor heating received through Zigbee2MQTT. READ ONLY.

One Icon controller is ONE Zigbee device carrying up to 15 rooms (endpoints 1 to 15) plus itself
(endpoint 232), all in one state message whose properties are suffixed by room. That does not fit
``DanfossDevice`` (one device, one reading), so Icon has its own model here, on purpose:
``classify_z2m_descriptor`` and ``decode_z2m_descriptor`` keep answering ``None`` for it, and no
caller of theirs (room coordinator, boiler relay, ...) can take a floor heating room for a radiator
head. There is no encoder: nothing in this module can build a command.

No such hardware was at hand. Sources: Danfoss's Zigbee API for the Icon Zigbee module and the Icon2
main controller (AM535029985638en-000102), Zigbee2MQTT's own definitions, and messages published by
owners (first generation: 2022; Icon2: 2024 and 2026).
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

# Zigbee2MQTT ``definition.model``.
ICON_MODELS = frozenset({"Icon", "Icon2"})
ICON_CONTROLLER_ZIGBEE_MODELS = frozenset({"0x0200", "0x0210", "0x0211"})
# Room thermostats. ``0x0042`` is Zigbee2MQTT's spelling of the Icon2 sensor, ``0x8042`` Danfoss's
# and the one an owner reads on the device.
ICON_ROOM_ZIGBEE_MODELS = frozenset(
    {
        *("0x8020", "0x8021", "0x8030", "0x8031", "0x8034", "0x8035"),
        *("0x8040", "0x8041", "0x8042", "0x0042"),
    }
)
ROOM_ENDPOINTS = range(1, 16)
CONTROLLER_ENDPOINT = 232

# The suffix is the endpoint's name: ``_l1`` ... ``_l16`` (controller) on Icon, ``_1`` ... ``_232``
# on Icon2. Both are read on either, since the names changed over Zigbee2MQTT's versions.
_CONTROLLER_SUFFIXES = ("_l16", "_232", "_l232")
_ROOM_PROPERTIES = (
    "local_temperature",
    "occupied_heating_setpoint",
    "output_status",
    "running_state",
    "battery",
    "temperature",
    "humidity",
    "room_status_code",
)
_ROOM_KEY = re.compile(rf"({'|'.join(_ROOM_PROPERTIES)})_l?(\d{{1,2}})")

STATUS_OK = "no_error"
STATUS_MISSING = "missing_rt"
# Room status codes (attribute 0x4100). Zigbee2MQTT names the first five and passes any other on as
# a number: the two battery ones, which only an Icon2 sends, are among those.
_ROOM_STATUS: dict[int, str] = {
    0x0000: STATUS_OK,
    0x0101: STATUS_MISSING,
    0x0201: "rt_touch_error",
    0x0401: "floor_sensor_short_circuit",
    0x0801: "floor_sensor_disconnected",
    0x1001: "battery_low",
    0x2001: "battery_critical",
}
# Not a fault to show: Danfoss says of the touch error "do not use (in an application)".
_NOT_A_PROBLEM = frozenset({STATUS_OK, "rt_touch_error"})


@dataclass
class IconRoom:
    """The last readings of one room (one endpoint). ``None`` = not reported, or not valid."""

    endpoint: int
    temperature: float | None = None  # °C, the room's air
    setpoint: float | None = None  # °C
    output_active: bool | None = None  # the room's actuators are open (heating OR cooling)
    battery: float | None = None  # %
    floor_temperature: float | None = None  # °C, only with a floor or infrared sensor
    humidity: float | None = None  # %, Icon2 only
    status: str | None = None

    @property
    def problem(self) -> bool | None:
        """Whether the controller reports a fault in this room; ``None`` when it said nothing."""
        return None if self.status is None else self.status not in _NOT_A_PROBLEM

    @property
    def reachable(self) -> bool:
        """False when the controller lost the room's thermostat.

        Zigbee2MQTT then keeps repeating the last readings (it drops the "invalid" marker of the
        room temperature): they must not be shown as current.
        """
        return self.status != STATUS_MISSING


@dataclass
class IconDevice:
    """One Icon Zigbee device: a controller and its rooms, or a thermostat paired on its own."""

    id: str
    name: str
    generation: int | None  # 1 or 2; None when the descriptor does not tell
    is_controller: bool
    # Rooms the device declares; None while Zigbee2MQTT has not listed its endpoints yet.
    declared_rooms: frozenset[int] | None = None
    online: bool = False
    software_build_id: str | None = None
    # Rooms that exist: declared (when known) AND heard from. An empty endpoint is never here.
    rooms: dict[int, IconRoom] = field(default_factory=dict)
    system_status: str | None = None
    cooling: bool | None = None  # cold water in the pipes; None when not reported

    def action(self, room: IconRoom) -> str | None:
        """``heating``, ``cooling`` or ``idle``; ``None`` when unknown or no longer current.

        The output only says that the actuators are open: with cold water in the pipes, Zigbee2MQTT
        still calls that ``heat``.
        """
        if room.output_active is None or not room.reachable:
            return None
        if not room.output_active:
            return "idle"
        return "cooling" if self.cooling else "heating"


def _text(value: Any) -> str:
    return str(value or "").strip()


def is_icon_descriptor(entry: Mapping[str, Any]) -> bool:
    """True for an Icon or Icon2 entry of ``<prefix>/bridge/devices``."""
    defn = entry.get("definition")
    defn = defn if isinstance(defn, Mapping) else {}
    vendor = _text(defn.get("vendor")).lower()
    maker = _text(entry.get("manufacturer")).lower()
    if vendor == "danfoss" and _text(defn.get("model")) in ICON_MODELS:
        return True
    # No definition yet, or a converter of the user's own: the Zigbee names remain.
    return "danfoss" in (vendor, maker) and _text(entry.get("model_id")) in (
        ICON_CONTROLLER_ZIGBEE_MODELS | ICON_ROOM_ZIGBEE_MODELS
    )


def _endpoints(entry: Mapping[str, Any]) -> dict[int, Mapping[str, Any]] | None:
    raw = entry.get("endpoints")
    if not isinstance(raw, Mapping) or not raw:
        return None
    return {
        int(key): value
        for key, value in raw.items()
        if str(key).isdecimal() and isinstance(value, Mapping)
    }


def _is_room_endpoint(number: int, endpoint: Mapping[str, Any]) -> bool:
    if number not in ROOM_ENDPOINTS:
        return False
    clusters = endpoint.get("clusters")
    inputs = clusters.get("input") if isinstance(clusters, Mapping) else None
    # Clusters not listed: the number alone, reserved for rooms, is enough.
    return not isinstance(inputs, list) or "hvacThermostat" in inputs


def _generation(entry: Mapping[str, Any], model_id: str) -> int | None:
    defn = entry.get("definition")
    model = _text(defn.get("model")) if isinstance(defn, Mapping) else ""
    if model in ICON_MODELS:
        return 2 if model == "Icon2" else 1
    if model_id in ("0x0210", "0x0211", "0x8040", "0x8041", "0x8042", "0x0042"):
        return 2
    # The 24 V thermostats (0x8020, 0x8021) exist in both.
    return 1 if model_id in ("0x0200", "0x8030", "0x8031", "0x8034", "0x8035") else None


def decode_icon_descriptor(entry: Mapping[str, Any]) -> IconDevice | None:
    """Build an ``IconDevice`` from a ``<prefix>/bridge/devices`` entry; ``None`` if not an Icon.

    A controller is known by its own endpoint (232) first: owners have seen Zigbee2MQTT show a
    controller under the model id of one of its thermostats.
    """
    if not is_icon_descriptor(entry):
        return None
    model_id = _text(entry.get("model_id"))
    endpoints = _endpoints(entry)
    ieee = _text(entry.get("ieee_address"))
    name = _text(entry.get("friendly_name")) or ieee
    if endpoints is None:
        controller = model_id in ICON_CONTROLLER_ZIGBEE_MODELS
        declared = None
    else:
        controller = CONTROLLER_ENDPOINT in endpoints or model_id in ICON_CONTROLLER_ZIGBEE_MODELS
        declared = frozenset(n for n, ep in endpoints.items() if _is_room_endpoint(n, ep))
    return IconDevice(
        id=ieee or name,
        name=name,
        generation=_generation(entry, model_id),
        is_controller=controller,
        declared_rooms=declared,
        online=not bool(entry.get("disabled", False)),
        software_build_id=_text(entry.get("software_build_id")) or None,
    )


def update_icon_descriptor(dev: IconDevice, fresh: IconDevice) -> None:
    """Take the identity of ``fresh`` (a newer descriptor of ``dev``) and keep the readings.

    A room the device no longer declares is dropped. Availability is not touched.
    """
    dev.name = fresh.name
    dev.generation = fresh.generation
    dev.is_controller = fresh.is_controller
    dev.declared_rooms = fresh.declared_rooms
    dev.software_build_id = fresh.software_build_id
    if dev.declared_rooms is not None:
        dev.rooms = {n: r for n, r in dev.rooms.items() if n in dev.declared_rooms}


def _within(value: Any, low: float, high: float) -> float | None:
    """A finite number in range, else ``None``: every "invalid" marker falls outside."""
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value):
        return None
    return float(value) if low <= value <= high else None


def _status(value: Any) -> str | None:
    if isinstance(value, str):
        return value.strip().lower() or None
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return _ROOM_STATUS.get(value, f"unknown_0x{value & 0xFFFF:04x}")


def _output(value: Any) -> bool | None:
    word = value.strip().lower() if isinstance(value, str) else None
    if word in ("active", "heat"):
        return True
    return False if word in ("inactive", "idle") else None


def _apply_room(room: IconRoom, values: Mapping[str, Any]) -> None:
    if "local_temperature" in values:
        room.temperature = _within(values["local_temperature"], -20.0, 60.0)
    if "occupied_heating_setpoint" in values:
        room.setpoint = _within(values["occupied_heating_setpoint"], 4.0, 35.0)
    if "battery" in values:
        room.battery = _within(values["battery"], 0.0, 100.0)
    if "temperature" in values:
        # -327.68 = no floor sensor. The rest is the range Danfoss gives for that sensor.
        room.floor_temperature = _within(values["temperature"], -20.0, 99.9)
    if "humidity" in values:
        room.humidity = _within(values["humidity"], 0.0, 100.0)
    if "room_status_code" in values:
        room.status = _status(values["room_status_code"])
    # ``running_state`` is only Zigbee2MQTT's copy of ``output_status``.
    for key in ("output_status", "running_state"):
        if key in values:
            room.output_active = _output(values[key])
            break


def decode_icon_state(dev: IconDevice, payload: Mapping[str, Any]) -> IconDevice:
    """Apply a ``<prefix>/<friendly_name>`` state message onto ``dev`` and return it.

    A message may be partial: what it leaves out keeps its last value. A room only appears once a
    real value came for it: Zigbee2MQTT publishes ``null`` for the rooms that do not exist.
    """
    by_room: dict[int, dict[str, Any]] = {}
    for key, value in payload.items():
        if match := _ROOM_KEY.fullmatch(key):
            by_room.setdefault(int(match[2]), {})[match[1]] = value
    if not dev.is_controller:
        # A thermostat on its own may come without a suffix (older or personal converters).
        bare = {key: payload[key] for key in _ROOM_PROPERTIES if key in payload}
        if bare:
            by_room[1] = {**bare, **by_room.get(1, {})}

    for number, values in by_room.items():
        if number not in ROOM_ENDPOINTS:
            continue
        if dev.declared_rooms is not None and number not in dev.declared_rooms:
            continue
        room = dev.rooms.get(number)
        if room is None:
            if all(value is None for value in values.values()):
                continue
            room = dev.rooms[number] = IconRoom(number)
        _apply_room(room, values)

    for suffix in _CONTROLLER_SUFFIXES:
        if (key := f"system_status_code{suffix}") in payload:
            status = payload[key]
            dev.system_status = None if status is None else str(status)
        if (key := f"system_status_water{suffix}") in payload:
            water = payload[key]
            dev.cooling = None if water is None else water == "cool_water_flow_in_pipes"
    return dev
