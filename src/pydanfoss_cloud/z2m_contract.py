"""Shared v2.x Zigbee2MQTT <-> DanfossDevice contract codec (``ha-danfoss-ally``
``docs/architecture/companion-contract.md``).

Used on both sides of the Mosquitto broker:

1. **Bridge side (`danfoss2mqtt`)**: ``encode_z2m_descriptor`` and ``encode_z2m_state`` serialize
   any ``DanfossDevice`` (radiator head ``014G2461`` / ``03wvrwpv``, room sensor ``014G2480`` /
   ``mxzo5rhf``, or boiler relay ``ypieax1h``) into the exact Zigbee2MQTT JSON dialect.
2. **Companion side (`ha-danfoss-ally` v2)**: ``decode_z2m_descriptor``, ``decode_z2m_state``, and
   ``encode_z2m_set_command`` normalize devices and states coming from **either** ``zigbee2mqtt`` or
   ``danfoss2mqtt`` into the same ``DanfossDevice`` model and build ``<prefix>/<name>/set``.
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from typing import Any

from .const import SETPOINT_MAX, SETPOINT_MIN, WHITE_LABEL_HEADS
from .decode import DanfossDevice
from .icon_cloud import encode_cloud_icon_state

# Known Danfoss models across Zigbee2MQTT and Tuya path 1a.
HEAD_MODELS = frozenset({"014G2461", "014G2463", "03wvrwpv", "Ally eTRV"})
# Model ids an Ally head itself reports over Zigbee: all there is to go by before Zigbee2MQTT has a
# definition for it. Trusted only when the device also names Danfoss as its maker.
HEAD_ZIGBEE_MODELS = frozenset({"eTRV0100", "eTRV0101", "eTRV0103"})
SENSOR_MODELS = frozenset({"014G2480", "mxzo5rhf"})
# The boiler relay's Danfoss code number is 014G2479. 014G2400 is the Ally Gateway's, kept as an
# alias: early captures used it for the relay, and bridges in service still publish it. BRL01 is the
# Zigbee model id the relay itself reports, hence its model in Zigbee2MQTT's generated definition.
RELAY_MODELS = frozenset({"014G2479", "014G2400", "BRL01", "ypieax1h", "Ally Boiler Relay"})


def clean_friendly_name(name: str, fallback: str = "") -> str:
    """Return a topic-safe Zigbee2MQTT ``friendly_name``."""
    raw = (name or fallback or "").strip() or fallback
    for ch in ("/", "+", "#"):
        raw = raw.replace(ch, "_")
    return raw


# Danfoss window-open state (Zigbee attribute 0x4000, also pushed by the cloud as DP 199) as
# Zigbee2MQTT names it on ``window_open_internal``.
WINDOW_OPEN_INTERNAL_TEXT: dict[int, str] = {
    0: "quarantine",
    1: "closed",
    2: "hold",
    3: "open",
    4: "external_open",
}


def window_open_internal_text(raw: Any) -> str | None:
    """Zigbee2MQTT's ``window_open_internal`` text for a raw window state, or None if unknown.

    The local tunnel and the cloud push give the attribute's integer (1 = closed); Zigbee2MQTT
    publishes the enum's name, which is what a consumer of this dialect expects. A value already
    in text is passed through when it is one of the names; anything else is dropped rather than
    published as a number nobody decodes.
    """
    if isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return WINDOW_OPEN_INTERNAL_TEXT.get(raw)
    if isinstance(raw, str):
        low = raw.strip().lower()
        return low if low in WINDOW_OPEN_INTERNAL_TEXT.values() else None
    return None


def programming_mode_to_z2m(schedule_active: bool | None, preheat: bool | None) -> str | None:
    """Map ``(schedule_active, preheat)`` (DP 172 bits 0 & 1 / tunnel 0x0025) to Z2M's enum."""
    if schedule_active is None:
        return None
    if not schedule_active:
        return "setpoint"
    return "schedule_with_preheat" if preheat else "schedule"


def programming_mode_from_z2m(mode: Any) -> tuple[bool | None, bool | None]:
    """Inverse of ``programming_mode_to_z2m``: Z2M enum -> ``(schedule_active, preheat)``."""
    if not isinstance(mode, str):
        return None, None
    m = mode.strip().lower()
    if m == "setpoint":
        return False, False
    if m == "schedule":
        return True, False
    if m in ("schedule_with_preheat", "eco"):
        return True, True
    return None, None


# --- Bridge side: DanfossDevice -> Zigbee2MQTT JSON --------------------------------------------


def encode_z2m_descriptor(dev: DanfossDevice) -> dict[str, Any]:
    """Build a ``<prefix>/bridge/devices`` entry for ``dev`` (head, sensor, relay or Icon room)."""
    base = dev.node_id or dev.id or ""
    ieee = base if base.startswith("0x") else f"0x{base}"
    if dev.is_sensor:
        model = "014G2480"
        desc = "Danfoss Ally temperature and humidity sensor"
    elif dev.is_relay:
        model = "014G2400"
        desc = "Danfoss Ally boiler relay"
    elif dev.is_floor_heating:
        model = "Icon"
        desc = "Danfoss Icon room thermostat (read only)"
    else:
        model = "014G2461"
        desc = "Danfoss Ally radiator thermostat"

    entry: dict[str, Any] = {
        "friendly_name": clean_friendly_name(dev.name, dev.id),
        "ieee_address": ieee,
        "type": "EndDevice",
        "supported": True,
        "disabled": False,
        "definition": {
            "vendor": "Danfoss",
            "model": model,
            "description": desc,
        },
        "danfoss": {
            "dev_id": dev.id,
            "product_id": dev.product_id,
            "mesh_id": dev.mesh_id,
            "category": dev.category,
        },
    }
    # Zigbee2MQTT's own firmware fields, at the top level like Z2M: only when the version was read
    # (``date_code`` is not known on this path and stays empty).
    if dev.software_build_id:
        entry["software_build_id"] = dev.software_build_id
        entry["date_code"] = ""
    return entry


def encode_z2m_state(
    dev: DanfossDevice,
    local_attrs: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Serialize ``dev`` (+ optional tunnel attributes) to a ``<prefix>/<name>`` state dict."""
    if dev.is_floor_heating:
        return encode_cloud_icon_state(dev.dps)

    if dev.is_sensor:
        out_sensor: dict[str, Any] = {}
        if dev.temperature is not None:
            out_sensor["temperature"] = dev.temperature
        if dev.humidity is not None:
            out_sensor["humidity"] = dev.humidity
        if dev.battery is not None:
            out_sensor["battery"] = dev.battery
        return out_sensor

    if dev.is_relay:
        if dev.relay_on is None:
            return {}
        return {
            "state": "ON" if dev.relay_on else "OFF",
            "relay_on": dev.relay_on,
        }

    out: dict[str, Any] = {"system_mode": "heat"}
    if dev.temperature is not None:
        out["local_temperature"] = dev.temperature
    if dev.setpoint is not None:
        out["occupied_heating_setpoint"] = dev.setpoint
    if dev.valve_opening is not None:
        out["pi_heating_demand"] = dev.valve_opening
    if dev.load_estimate is not None:
        out["load_estimate"] = dev.load_estimate
    heating = dev.heating
    if heating is not None:
        out["running_state"] = "heat" if heating else "idle"
    if dev.preheating is not None:
        out["preheat_status"] = dev.preheating
    if dev.battery is not None:
        out["battery"] = dev.battery
    if dev.window_open is not None:
        out["window_open"] = dev.window_open
    if dev.window_detection is not None:
        out["window_open_feature"] = dev.window_detection
    if dev.radiator_covered is not None:
        out["radiator_covered"] = dev.radiator_covered
    if dev.child_lock is not None:
        out["keypad_lockout"] = "lock" if dev.child_lock else "unlock"
    if dev.max_setpoint is not None:
        out["max_heat_setpoint_limit"] = dev.max_setpoint
    if dev.min_setpoint is not None:
        out["min_heat_setpoint_limit"] = dev.min_setpoint
    if dev.heat_request is not None:
        out["heat_required"] = dev.heat_request
    if dev.mounting is not None:
        out["mounted_mode_active"] = dev.mounting
    prog_mode = programming_mode_to_z2m(dev.schedule_active, dev.preheat)
    if prog_mode is not None:
        out["programming_operation_mode"] = prog_mode
    if dev.viewing_direction is not None:
        out["viewing_direction"] = dev.viewing_direction
    if dev.orientation is not None:
        out["thermostat_orientation"] = dev.orientation.strip().lower() == "vertical"

    if local_attrs:
        for src_key, z2m_key in (
            ("setpoint_source", "setpoint_change_source"),
            ("radiator_covered", "radiator_covered"),
            ("heat_available", "heat_available"),
            ("regulation_speed", "algorithm_scale_factor"),
            ("setpoint_offset", "regulation_setpoint_offset"),
            ("descale_day", "day_of_week"),
            ("descale_time", "trigger_time"),
            ("adaptation_run", "adaptation_run_status"),
        ):
            if local_attrs.get(src_key) is not None:
                out[z2m_key] = local_attrs[src_key]
        window = window_open_internal_text(local_attrs.get("window_state"))
        if window is not None:
            out["window_open_internal"] = window

    ext: dict[str, Any] = {}
    if dev.setpoints:
        ext["setpoints"] = dict(dev.setpoints)
    if dev.mode is not None:
        ext["mode"] = dev.mode
    # Publish an explicit empty list when a fault DP was read and decoded to no active fault, so a
    # consumer tells "no fault" from "unknown" (regulation-descriptor faults.active). Omit the key
    # only when NEITHER fault DP (45 / 184) was present: ``_apply_dps`` leaves ``faults`` empty both
    # for "DP read, no bit set" and for "DP absent", so guarding on the raw DPs is what tells them
    # apart. A persistent consumer (ha-danfoss-ally keeps the device and overwrites ``faults`` only
    # on a list) would otherwise keep a cleared fault stale.
    if dev.faults or "45" in dev.dps or "184" in dev.dps:
        ext["faults"] = list(dev.faults)
    if ext:
        out["danfoss"] = ext
    return out


# --- Companion side: Zigbee2MQTT / danfoss2mqtt JSON -> DanfossDevice --------------------------


def _descriptor_model(entry: dict[str, Any]) -> tuple[str, str]:
    """``(vendor, model)`` of a descriptor, the vendor in lower case.

    Before Zigbee2MQTT has a definition for it (interview not finished), a white-label head only
    shows its Zigbee names: a Hive head says it is made by Danfoss, model ``TRV001``. It must not
    pass for a Danfoss head meanwhile, so that pair gives the white-label model.
    """
    defn = entry.get("definition") or {}
    vendor = str(defn.get("vendor") or entry.get("manufacturer") or "").strip().lower()
    model = str(defn.get("model") or entry.get("model_id") or "").strip()
    if "danfoss" in vendor:
        for known, brand in WHITE_LABEL_HEADS.items():
            if model in brand.zigbee_models:
                return vendor, known
    return vendor, model


def classify_z2m_descriptor(entry: dict[str, Any]) -> str | None:
    """Return ``"head"``, ``"sensor"``, or ``"relay"`` if ``entry`` is Danfoss, else ``None``.

    An Ally head sold under another brand (``WHITE_LABEL_HEADS``) is a ``"head"`` too.

    Only known models are classified. Danfoss also makes Zigbee devices that are none of the three
    (Icon and Icon2 floor heating controllers, a repeater): they give ``None``, like any device of
    another brand. Guessing from the vendor or the description made writable heads of them.
    """
    danfoss_meta = entry.get("danfoss")
    if isinstance(danfoss_meta, dict) and danfoss_meta.get("category") in (
        "head",
        "sensor",
        "relay",
    ):
        return str(danfoss_meta["category"])

    vendor, model = _descriptor_model(entry)

    if model in HEAD_MODELS or model in WHITE_LABEL_HEADS:
        return "head"
    if model in SENSOR_MODELS:
        return "sensor"
    if model in RELAY_MODELS:
        return "relay"
    # A converter of the user's own may name the head as it likes: its Zigbee model id remains.
    zigbee_model = str(entry.get("model_id") or "").strip()
    if "danfoss" in vendor and (model in HEAD_ZIGBEE_MODELS or zigbee_model in HEAD_ZIGBEE_MODELS):
        return "head"
    return None


def decode_z2m_descriptor(entry: dict[str, Any]) -> DanfossDevice | None:
    """Build an initial ``DanfossDevice`` from a ``<prefix>/bridge/devices`` entry.

    Works identically for native ``zigbee2mqtt`` entries and ``danfoss2mqtt`` entries.
    Returns ``None`` for non-Danfoss devices (e.g. a Sonoff router or Aqara contact sensor on z2m)
    and for Danfoss models this library does not know (see ``classify_z2m_descriptor``).
    """
    category = classify_z2m_descriptor(entry)
    if category is None:
        return None

    raw_meta = entry.get("danfoss")
    danfoss_meta: dict[str, Any] = raw_meta if isinstance(raw_meta, dict) else {}
    ieee = str(entry.get("ieee_address") or "").strip()
    friendly = str(entry.get("friendly_name") or ieee).strip()
    dev_id = str(danfoss_meta.get("dev_id") or ieee or friendly)
    product_id = str(danfoss_meta.get("product_id") or _descriptor_model(entry)[1]) or None

    return DanfossDevice(
        id=dev_id,
        name=friendly,
        category=category,
        product_id=product_id,
        node_id=ieee.removeprefix("0x") if ieee else None,
        mesh_id=danfoss_meta.get("mesh_id"),
        online=not bool(entry.get("disabled", False)),
        software_build_id=_build_id(entry.get("software_build_id")),
        from_cloud_bridge=isinstance(raw_meta, dict),
    )


def _build_id(value: Any) -> str | None:
    """``software_build_id`` of a descriptor (Z2M or danfoss2mqtt): a non-empty string or None."""
    if isinstance(value, str) and value.strip():
        return value.strip()
    if isinstance(value, int | float) and not isinstance(value, bool):
        return str(value)
    return None


# Zigbee2MQTT ``adaptation_run_status`` values (attribute 0x404D, bitmap: 1 in progress, 2 found,
# 4 lost) that mean "a run is going on now"; ``danfoss2mqtt`` may carry the raw number.
_ADAPTATION_RUNNING_TEXT = frozenset({"in_progress", "lost_in_progress"})
_ADAPTATION_RUNNING_RAW = frozenset({1, 5})
# How far above its setpoint (°C) the room must be before an adapting head's demand is discounted.
# The head's own regulation offset, when positive, is added; not reported, its largest value is.
ADAPTATION_MARGIN_C = 2.0
MAX_REGULATION_OFFSET_C = 2.5
# How long (s) after the last message showing the run its demand may still be discounted. A head
# drops ``heat_required`` one or two reports (57 to 121 s measured, 63 runs) after it reports the
# end of the run, itself up to a report (60 s) after that last message; plus one missed report.
ADAPTATION_TAIL_S = 240.0
# A measured temperature outside this range (°C) is not trusted (sensor fault, "invalid" marker).
_PLAUSIBLE_TEMPERATURE_C = (0.0, 50.0)


def _number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value):
        return None
    return float(value)


def is_adaptation_only(payload: Mapping[str, Any]) -> bool:
    """Whether a head's heat demand comes from its adaptation run alone (pure, one state message).

    During an adaptation run the head opens its valve and reports ``heat_required`` to learn the
    valve's characteristic, whatever the room needs. True only when this message proves all of:

    - a run is in progress;
    - the measured temperature is at least ``ADAPTATION_MARGIN_C`` above the active setpoint, plus
      the regulation offset (``regulation_setpoint_offset``) when it raises the target;
    - no preheat can explain the demand: during a preheat the active setpoint may still be the
      setback. ``programming_operation_mode`` must say that preheat is not enabled; a false
      ``preheat_status`` is not enough, since Zigbee2MQTT configures no report for it;
    - the temperature is the room's: with ``radiator_covered`` the head's own sensor is too close to
      the radiator, so an external measurement is required. Whenever one is present, the lower of
      the two temperatures is used.

    Anything missing, unreadable or closer to the setpoint gives False: the demand then counts.
    """
    return _adaptation_running(payload) is True and _room_needs_no_heat(payload)


def _adaptation_running(payload: Mapping[str, Any]) -> bool | None:
    """Whether the head reports a run in progress; None when it reports no readable status."""
    status = payload.get("adaptation_run_status")
    if isinstance(status, str):
        return status.strip().lower() in _ADAPTATION_RUNNING_TEXT
    number = _number(status)
    return None if number is None else number in _ADAPTATION_RUNNING_RAW


def _room_needs_no_heat(payload: Mapping[str, Any]) -> bool:
    """The proofs of ``is_adaptation_only`` other than the run itself."""
    if programming_mode_from_z2m(payload.get("programming_operation_mode"))[1] is not False:
        return False
    if payload.get("preheat_status") not in (None, False):
        return False

    setpoint = _number(payload.get("occupied_heating_setpoint"))
    temperature = _number(payload.get("local_temperature"))
    if setpoint is None or temperature is None:
        return False
    external_raw = _number(payload.get("external_measured_room_sensor"))  # 0.01 °C, -8000 = off
    external = None if external_raw is None or external_raw <= -8000 else external_raw / 100
    if external is None and payload.get("radiator_covered") not in (None, False):
        return False
    low, high = _PLAUSIBLE_TEMPERATURE_C
    readings = [temperature] if external is None else [temperature, external]
    if not all(low <= t <= high for t in readings):
        return False
    if not SETPOINT_MIN <= setpoint <= SETPOINT_MAX:
        return False
    offset = _number(payload.get("regulation_setpoint_offset"))
    raised = MAX_REGULATION_OFFSET_C if offset is None else max(0.0, offset)
    return min(readings) >= setpoint + raised + ADAPTATION_MARGIN_C


def _note_adaptation(dev: DanfossDevice, payload: Mapping[str, Any], now: float | None) -> None:
    """Set ``dev.adaptation_only`` from this message, and from the run that just ended.

    A head reports the end of its run one or two reports before it drops ``heat_required``. That
    tail is discounted too, for ``ADAPTATION_TAIL_S`` at most, while each message still proves that
    the room needs no heat. Anything else ends the tail for good (no demand, a setpoint raised, a
    proof missing): the next demand counts. Without a clock (``now``), there is no tail.
    """
    demand = bool(payload.get("heat_required"))
    if is_adaptation_only(payload):
        dev.adaptation_only = True
        dev.adaptation_seen_at = now if demand else None
        return
    seen_at = dev.adaptation_seen_at
    dev.adaptation_only = (
        demand
        and now is not None
        and seen_at is not None
        and 0 <= now - seen_at <= ADAPTATION_TAIL_S
        and _adaptation_running(payload) is False
        and _room_needs_no_heat(payload)
    )
    if not dev.adaptation_only:
        dev.adaptation_seen_at = None


def decode_z2m_state(
    dev: DanfossDevice,
    payload: dict[str, Any],
    *,
    online: bool | None = None,
    now: float | None = None,
) -> DanfossDevice:
    """Apply a ``<prefix>/<friendly_name>`` state JSON (from ``zigbee2mqtt`` or ``danfoss2mqtt``)
    onto ``dev`` and return the updated ``DanfossDevice``.

    ``now`` is the reception time on the caller's own monotonic clock. It only serves to discount
    the demand left just after an adaptation run (``ADAPTATION_TAIL_S``); without it, that demand
    counts.
    """
    if online is not None:
        dev.online = online

    if dev.is_sensor:
        if "temperature" in payload and payload["temperature"] is not None:
            dev.temperature = float(payload["temperature"])
        if "humidity" in payload and payload["humidity"] is not None:
            dev.humidity = float(payload["humidity"])
        if "battery" in payload and payload["battery"] is not None:
            dev.battery = float(payload["battery"])
        return dev

    if dev.is_relay:
        if "relay_on" in payload and isinstance(payload["relay_on"], bool):
            dev.relay_on = payload["relay_on"]
        elif "state" in payload and isinstance(payload["state"], str):
            dev.relay_on = payload["state"].strip().upper() == "ON"
        return dev

    if "local_temperature" in payload and payload["local_temperature"] is not None:
        dev.temperature = float(payload["local_temperature"])
    if "occupied_heating_setpoint" in payload and payload["occupied_heating_setpoint"] is not None:
        dev.setpoint = float(payload["occupied_heating_setpoint"])
    elif (
        "occupied_heating_setpoint_scheduled" in payload
        and payload["occupied_heating_setpoint_scheduled"] is not None
    ):
        dev.setpoint = float(payload["occupied_heating_setpoint_scheduled"])
    if "pi_heating_demand" in payload and payload["pi_heating_demand"] is not None:
        dev.valve_opening = float(payload["pi_heating_demand"])
    if "load_estimate" in payload:
        raw_le = payload["load_estimate"]
        if raw_le is None:
            dev.load_estimate = None
        elif not isinstance(raw_le, bool):
            try:
                le = int(raw_le)
                dev.load_estimate = None if le == -8000 else le
            except (ValueError, TypeError):
                pass
    if "load_balancing_enable" in payload:
        # Strict: only a real boolean counts; anything else leaves the head "not reported".
        lbe = payload["load_balancing_enable"]
        dev.load_balancing_enable = lbe if isinstance(lbe, bool) else None
    if "radiator_covered" in payload:
        rc = payload["radiator_covered"]
        dev.radiator_covered = rc if isinstance(rc, bool) else None
    if "running_state" in payload and isinstance(payload["running_state"], str):
        rs = payload["running_state"].strip().lower()
        dev.state = "Heat" if rs in ("heat", "heating") else "NoHeat"
    if dev.from_cloud_bridge:
        # Its states are whole: a missing key means unknown. Not read from a native Zigbee2MQTT
        # head, where no report is configured for it: an old "true" could stay for good.
        ps = payload.get("preheat_status")
        dev.preheating = ps if isinstance(ps, bool) else None
    if "battery" in payload and payload["battery"] is not None:
        dev.battery = float(payload["battery"])

    if "window_open" in payload and isinstance(payload["window_open"], bool):
        dev.window_open = payload["window_open"]
        dev.window_open_internal = None
    elif "window_open_internal" in payload:
        wi = payload["window_open_internal"]
        if isinstance(wi, bool):
            dev.window_open = wi
            dev.window_open_internal = "open" if wi else "closed"
        elif isinstance(wi, str):
            norm_wi = wi.strip().lower()
            dev.window_open_internal = norm_wi
            dev.window_open = norm_wi in ("open", "external_open")

    if "window_open_feature" in payload and payload["window_open_feature"] is not None:
        dev.window_detection = bool(payload["window_open_feature"])

    if "keypad_lockout" in payload and payload["keypad_lockout"] is not None:
        kl = payload["keypad_lockout"]
        if isinstance(kl, bool):
            dev.child_lock = kl
        elif isinstance(kl, str):
            low = kl.strip().lower()
            dev.child_lock = low.startswith("lock") or low in ("true", "on", "1")

    if "max_heat_setpoint_limit" in payload and payload["max_heat_setpoint_limit"] is not None:
        dev.max_setpoint = float(payload["max_heat_setpoint_limit"])
    if "min_heat_setpoint_limit" in payload and payload["min_heat_setpoint_limit"] is not None:
        dev.min_setpoint = float(payload["min_heat_setpoint_limit"])
    if "day_of_week" in payload and payload["day_of_week"] is not None:
        dev.exercise_day = str(payload["day_of_week"]).strip().lower()
    if "trigger_time" in payload and payload["trigger_time"] is not None:
        # Kept as reported: "undefined", or a number echoed by a bad write, must show as a drift.
        dev.exercise_time = str(payload["trigger_time"]).strip().lower()
    if "heat_required" in payload and payload["heat_required"] is not None:
        dev.heat_request = bool(payload["heat_required"])
    # A partial message (a new setpoint, say) drops an earlier True.
    _note_adaptation(dev, payload, now)
    if "mounted_mode_active" in payload and payload["mounted_mode_active"] is not None:
        dev.mounting = bool(payload["mounted_mode_active"])

    if "programming_operation_mode" in payload:
        sched, pre = programming_mode_from_z2m(payload["programming_operation_mode"])
        if sched is not None:
            dev.schedule_active = sched
            dev.preheat = pre

    if "viewing_direction" in payload and payload["viewing_direction"] is not None:
        vd = payload["viewing_direction"]
        if isinstance(vd, bool):
            dev.viewing_direction = vd
        elif isinstance(vd, str):
            dev.viewing_direction = vd.strip().lower() in (
                "flipped",
                "inverted",
                "reverse",
                "true",
                "on",
                "1",
            )
        else:
            dev.viewing_direction = bool(vd)
    if "thermostat_orientation" in payload and payload["thermostat_orientation"] is not None:
        to = payload["thermostat_orientation"]
        if isinstance(to, bool):
            dev.orientation = "Vertical" if to else "Horizontal"
        elif isinstance(to, str):
            low = to.strip().lower()
            if low in ("vertical", "true", "on", "1"):
                dev.orientation = "Vertical"
            elif low in ("horizontal", "false", "off", "0"):
                dev.orientation = "Horizontal"
        else:
            dev.orientation = "Vertical" if bool(to) else "Horizontal"

    ext = payload.get("danfoss")
    if isinstance(ext, dict):
        if isinstance(ext.get("setpoints"), dict):
            dev.setpoints = {
                str(k): float(v) for k, v in ext["setpoints"].items() if isinstance(v, (int, float))
            }
        if isinstance(ext.get("mode"), str):
            dev.mode = ext["mode"]
        if isinstance(ext.get("faults"), list):
            dev.faults = list(ext["faults"])

    return dev


# Zigbee2MQTT ``day_of_week`` values the coordinator writes ("away_or_vacation", which means "not
# defined", is left out on purpose).
EXERCISE_DAYS: tuple[str, ...] = (
    "monday",
    "tuesday",
    "wednesday",
    "thursday",
    "friday",
    "saturday",
    "sunday",
)
_EXERCISE_TIME = re.compile(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]")


def is_exercise_day(value: Any) -> bool:
    """Whether ``value`` is a lower-case English weekday name."""
    return isinstance(value, str) and value in EXERCISE_DAYS


def is_exercise_time(value: Any) -> bool:
    """Whether ``value`` is a time of day as ``"HH:MM"`` text (00:00 to 23:59, zero-padded)."""
    return isinstance(value, str) and _EXERCISE_TIME.fullmatch(value) is not None


# --- Companion -> Bridge command builder (<prefix>/<friendly_name>/set) ------------------------


def encode_z2m_set_command(
    *,
    setpoint: float | None = None,
    setpoint_scheduled: bool = False,
    max_setpoint: float | None = None,
    min_setpoint: float | None = None,
    child_lock: bool | None = None,
    window_detection: bool | None = None,
    preheat: bool | None = None,
    external_sensor_temp_c: float | None = None,
    window_open_external: bool | None = None,
    load_room_mean: int | None = None,
    exercise_day: str | None = None,
    exercise_time: str | None = None,
) -> dict[str, Any]:
    """Build a ``<prefix>/<friendly_name>/set`` JSON command payload understood by both
    ``zigbee2mqtt`` and ``danfoss2mqtt``.

    ``setpoint_scheduled`` picks the property carrying the setpoint
    (``docs/z2m-parity.md`` §1): ``occupied_heating_setpoint`` for a user change (aggressive valve
    response), or ``occupied_heating_setpoint_scheduled`` for a change the coordinator makes on its
    own.

    ``exercise_day`` / ``exercise_time`` (weekly valve exercise) are for ``zigbee2mqtt`` only. The
    time must be ``"HH:MM"`` text: Zigbee2MQTT turns a number into "undefined", which silently
    disables the exercise, so anything else is refused here.
    """
    cmd: dict[str, Any] = {}
    if setpoint is not None:
        if not (5.0 <= setpoint <= 35.0) or not math.isclose(round(setpoint * 2), setpoint * 2):
            raise ValueError(f"setpoint {setpoint} out of range (5.0..35.0 °C, step 0.5)")
        prop = (
            "occupied_heating_setpoint_scheduled"
            if setpoint_scheduled
            else ("occupied_heating_setpoint")
        )
        cmd[prop] = float(setpoint)
    if max_setpoint is not None:
        cmd["max_heat_setpoint_limit"] = float(max_setpoint)
    if min_setpoint is not None:
        cmd["min_heat_setpoint_limit"] = float(min_setpoint)
    if child_lock is not None:
        cmd["keypad_lockout"] = "lock" if child_lock else "unlock"
    if window_detection is not None:
        cmd["window_open_feature"] = bool(window_detection)
    if preheat is not None:
        cmd["programming_operation_mode"] = "schedule_with_preheat" if preheat else "schedule"
    if external_sensor_temp_c is not None:
        # Z2M / Danfoss attribute 0x4015 is in 0.01 °C (-8000 = disabled).
        cmd["external_measured_room_sensor"] = int(round(external_sensor_temp_c * 100))
    if window_open_external is not None:
        cmd["window_open_external"] = bool(window_open_external)
    if load_room_mean is not None:
        cmd["load_room_mean"] = int(load_room_mean)
    if exercise_day is not None:
        if not is_exercise_day(exercise_day):
            raise ValueError(f"exercise day {exercise_day!r} is not a weekday name")
        cmd["day_of_week"] = exercise_day
    if exercise_time is not None:
        if not is_exercise_time(exercise_time):
            raise ValueError(f'exercise time {exercise_time!r} is not "HH:MM" text')
        cmd["trigger_time"] = exercise_time
    if not cmd:
        raise ValueError("empty command payload")
    return cmd


__all__ = [
    "EXERCISE_DAYS",
    "HEAD_MODELS",
    "HEAD_ZIGBEE_MODELS",
    "RELAY_MODELS",
    "SENSOR_MODELS",
    "classify_z2m_descriptor",
    "clean_friendly_name",
    "decode_z2m_descriptor",
    "decode_z2m_state",
    "encode_z2m_descriptor",
    "encode_z2m_set_command",
    "encode_z2m_state",
    "is_adaptation_only",
    "is_exercise_day",
    "is_exercise_time",
    "programming_mode_from_z2m",
    "programming_mode_to_z2m",
    "window_open_internal_text",
]
