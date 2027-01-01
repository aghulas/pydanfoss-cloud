"""Danfoss Icon floor heating behind a Danfoss Ally gateway (Danfoss cloud). READ ONLY.

The cloud lists an Icon room thermostat like a radiator head, but the same DP number may mean
something else: DP 116 is a head's window detection and an Icon's highest floor temperature. So
``decode.decode_device`` gives it a category of its own (``floor_heating``), leaves the head fields
empty, and this module reads its DPs. ``CloudClient`` refuses its schedule, setpoint and settings.

The state is written like the one Zigbee2MQTT gives for an Icon thermostat on its own, which
``icon.decode_icon_state`` already reads.

NOT VERIFIED: no Icon at hand. The product ids and the meaning of the DPs come from one owner's
published notes (Virki, https://github.com/Virki-Workspace/danfoss-ally-is-tuya); no value was
compared with a real thermostat. What those notes leave open is left out rather than guessed.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any

# Mode (DP 2) -> DP of that mode's setpoint (tenths of °C).
_MODE_SETPOINT = {
    "at_home": "118",
    "leaving_home": "119",
    "pause": "120",
    "holiday": "121",
    "holiday_sat": "121",
    "manual": "114",
}


def _tenths(value: Any, low: float, high: float) -> float | None:
    """A reading in tenths of °C, or ``None`` when it is not a number in range."""
    if isinstance(value, bool) or not isinstance(value, int | float) or not math.isfinite(value):
        return None
    celsius = round(value / 10, 1)
    return celsius if low <= celsius <= high else None


def _word(value: Any) -> str | None:
    return value.strip().lower() if isinstance(value, str) else None


def _setpoint(dps: Mapping[str, Any]) -> float | None:
    """The setpoint in use, only when nothing contradicts it.

    The notes call DP 16 the active setpoint. On an Ally head it is the comfort one, whatever the
    mode. Until an owner tells which, it is given when DP 16 and the mode's own setpoint agree.
    """
    shown = _tenths(dps.get("16"), 4.0, 35.0)
    of_mode = _tenths(dps.get(_MODE_SETPOINT.get(str(dps.get("2")), "")), 4.0, 35.0)
    return shown if shown == of_mode else None


def _cold_water(dps: Mapping[str, Any]) -> bool | None:
    """Whether the system cools; ``None`` when the DPs say nothing, or disagree."""
    votes = set()
    for dp, cold, warm in (
        ("141", ("cool",), ("hot",)),
        ("125", ("cooling",), ("heating",)),
        ("3", ("cool", "cool_active"), ("heat", "heat_active")),
    ):
        word = _word(dps.get(dp))
        if word in cold:
            votes.add(True)
        elif word in warm:
            votes.add(False)
    return votes.pop() if len(votes) == 1 else None


def encode_cloud_icon_state(dps: Mapping[str, Any]) -> dict[str, Any]:
    """The DPs of an Icon room thermostat as a Zigbee2MQTT-like state.

    A reading that is missing or invalid is ``null``: a reader keeps the last value of a key that
    is left out.
    """
    battery = dps.get("34")
    if isinstance(battery, bool) or not isinstance(battery, int | float) or not 0 <= battery <= 100:
        battery = None
    cold = _cold_water(dps)
    output = _word(dps.get("140"))
    if output not in ("active", "inactive") or (output == "active" and cold is None):
        output = None  # open actuators: heating or cooling? Not said, so not shown
    return {
        "local_temperature": _tenths(dps.get("24"), -20.0, 60.0),
        "occupied_heating_setpoint": _setpoint(dps),
        "output_status": output,
        "battery": battery,
        # DP 124: a floor sensor is there. DP 101 means nothing without one.
        "temperature": _tenths(dps.get("101"), -20.0, 99.9) if dps.get("124") is True else None,
        "system_status_water_232": None
        if cold is None
        else ("cool_water_flow_in_pipes" if cold else "hot_water_flow_in_pipes"),
    }
