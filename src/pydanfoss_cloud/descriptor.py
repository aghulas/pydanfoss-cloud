"""The regulation descriptor of ``danfoss2mqtt``: one machine-readable document saying what the
bridge regulates, reads and writes, built from the fleet it already polls.

Published retained on ``<base_topic>/bridge/descriptor`` (``bridge_daemon`` does the publish and the
republish-on-structure-change). The format is the one of ``weishaupt2mqtt``
(``docs/regulation-descriptor.md`` / ``regulation-descriptor.schema.json`` at commit ``84c8fcb``,
fourth round of decisions); a frozen copy of the schema lives in ``tests/fixtures`` and the test
suite validates the output against it. This module is **pure**: no cloud call, no MQTT, no write to
a head. It only turns the already-decoded ``DanfossDevice`` fleet and its rooms into the descriptor
dict.

Fourth-round forms carried here: ``loop.actuators`` is a list of ``{role, parameter, field?}`` (a
head contributes one ``modulation`` on its valve opening); ``vendor_codes`` is a list of
``{code, source?}`` on each parameter (``vendor_code`` and ``loop.actuator`` are now refused by the
schema). A head's parameters are single-field, so its loop/watch points stay plain parameter keys.

Scope — **steps 1 to 3 of the roll-out, conformance level 1**. The document describes the structure
and the read/write bindings the running bridge has *today*; it never announces what the bridge does
not yet do (``docs/descripteur-danfoss-etat-des-lieux.md`` §7). So it carries, on purpose, **no**:

- ``bridge.write_limit`` — the bridge has no write limit yet (step 4);
- ``write.linked_bounds`` — the bridge does not hold the setpoint to a head's bounds yet (step 4);
- ``write.switches`` — the per-head "writable now" boolean does not exist yet (step 5);
- ``programs`` — the schedule is not on a retained topic yet (step 6).

The write *bindings* themselves stay, because the bridge does accept these writes today: a setpoint
on a verified head in a room, and the head settings when their option is open. ``write_state`` tells
the truth of each (``open`` / ``closed_here`` / ``unproven``), computed from the **structure** only
(the gate, the head's placement in a room, the verified product) — never from the live cloud-link
state, so the retained document does not flap when the link drops.

Where a label, a value label, a severity or a group title has **no source in the bridge or in the
Home Assistant integration** it is marked ``# invented`` below: those texts were agreed in the
état-des-lieux sketch (§6) and wait for a human review (``status`` is left out, level 3).

Access levels (``mqtt_level``) — **decided by Remi on 2026-12-02** (fifth round, D4; état des lieux,
table B #15): the setpoint and the schedule of a head are for the ``user``, every other setting is
for the ``installer``. The rule lives in one place, ``USER_LEVEL_WRITES`` / ``access_level``. The
schedule is not described yet (step 6), so nothing of it is announced; the rule is there for the day
it is.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from importlib.metadata import PackageNotFoundError, version
from typing import Any

from .const import WRITE_VERIFIED_PRODUCTS
from .decode import FAULT_BITS, DanfossDevice
from .head_settings import HeadSettingsGate
from .rooms import RoomState
from .z2m_contract import clean_friendly_name

SCHEMA = 1
BRIDGE_NAME = "danfoss2mqtt"
# The channel — a retained ``bridge/descriptor`` rather than an addition to the Zigbee2MQTT-style
# ``exposes`` (état des lieux §5, table B #14) — is TO CONFIRM with Remi: not asked in the fifth
# round of decisions (2026-12-02).
DESCRIPTOR_TOPIC = "bridge/descriptor"
INFO_TOPIC = "bridge/info"
ROOMS_BY_ID_TOPIC = "bridge/rooms_by_id"
LANGUAGES = ("en", "fr")

HEAD_MODEL = "014G2461"
SENSOR_MODEL = "014G2480"

# A room's device id and its key in ``bridge/rooms_by_id`` carry a ``room-`` prefix. The raw group
# id is a number; a bare numeric key reads like an array index to a controller (état des lieux R3).
# Prefixing removes the ambiguity, since no pointer then looks indexed. Decided by Remi on
# 2026-12-02 (fifth round, D5): the ``room-`` prefix is kept.
ROOM_ID_PREFIX = "room-"

# Access level of a write (``write.mqtt_level``), by what is written. Decided by Remi on 2026-12-02
# (fifth round, D4): the setpoint and the schedule of a head are for the user, everything else is
# for the installer. ``setpoint`` is the ``ParamSpec.writable`` route of the active setpoint;
# ``program`` is the schedule, which the bridge does not describe yet (step 6): the entry announces
# nothing today, it fixes the level the program's write will carry the day it is described.
LEVEL_USER = "user"
LEVEL_INSTALLER = "installer"
USER_LEVEL_WRITES: frozenset[str] = frozenset({"setpoint", "program"})


def access_level(write_kind: str) -> str:
    """The ``mqtt_level`` of a write: ``user`` for the setpoint and the program, ``installer`` for
    every other write (so a setting added later is installer-level unless listed above)."""
    return LEVEL_USER if write_kind in USER_LEVEL_WRITES else LEVEL_INSTALLER


def _room_device_id(group_id: str) -> str:
    return f"{ROOM_ID_PREFIX}{group_id}"


def pointer(*tokens: str) -> str:
    """The JSON Pointer (RFC 6901) of a value under these keys: ``/danfoss/setpoints/comfort``."""
    return "".join("/" + t.replace("~", "~0").replace("/", "~1") for t in tokens)


# A Danfoss setting has no manual code; its ``vendor_code`` is the vendor's variable name, the
# official Tuya DP name of the point (``dp_schema_officiel.md``). ``vendor_codes`` is a list of
# ``{code, source?}`` (tour 4), empty when none is known.
VENDOR_CODE_SOURCE = "Danfoss Ally Tuya product schema (03wvrwpv)"


def _vendor_codes(code: str | None) -> list[dict[str, str]]:
    return [{"code": code, "source": VENDOR_CODE_SOURCE}] if code else []


def bridge_version(override: str | None = None) -> str:
    """The running library version for ``bridge.version`` (the add-on pins a release of it)."""
    if override:
        return override
    try:
        return version("pydanfoss-cloud")
    except PackageNotFoundError:  # not installed as a dist (e.g. a bare checkout)
        return "0+unknown"


# --- The per-model table -----------------------------------------------------------------------
#
# One entry per state key a head publishes (``z2m_contract.encode_z2m_state``). ``pointer`` is the
# JSON Pointer into the head's state payload; ``write_key`` the key of the ``/set`` command the
# codec builds (``encode_z2m_set_command`` / ``head_settings.setting_dps``). ``writable`` says how
# the write is routed and is turned into a ``write_state`` by ``_write_state`` given the head's
# placement; it also gives the write's access level (``access_level``), never declared per entry.
# ``label_src`` records where the label comes from, for the review (``inv`` = invented).


@dataclass(frozen=True)
class ParamSpec:
    key: str  # leaf name, also the ``name`` of the parameter and the pointer's last token
    pointer: str  # JSON Pointer into the head state payload
    group: str
    kind: str  # live / setting / state / diagnostic
    label: dict[str, str]
    fields: list[dict[str, Any]]
    vendor_code: str | None = None
    dp: int | None = None
    writable: str = ""  # "" | "setpoint" | "setting" | "setting_min" | "none_closed"
    write_key: str | None = None
    risk: str | None = None
    label_src: str = "inv"  # provenance tag: HA translation key, or "inv" (invented)


def _num_field(
    unit: str, *, lo: float | None = None, hi: float | None = None, step: float | None = None
) -> list[dict[str, Any]]:
    fld: dict[str, Any] = {"name": "value", "type": "float", "unit": unit}
    if lo is not None:
        fld["min"] = lo
    if hi is not None:
        fld["max"] = hi
    if step is not None:
        fld["step"] = step
    return [fld]


def _enum_field(labels: dict[str, dict[str, str]]) -> list[dict[str, Any]]:
    return [{"name": "value", "type": "enum", "value_labels": labels}]


def _bool_field(labels: dict[str, dict[str, str]]) -> list[dict[str, Any]]:
    return [{"name": "value", "type": "boolean", "value_labels": labels}]


# Head state keys, in the order of the sketch (état des lieux §6).
HEAD_PARAMS: tuple[ParamSpec, ...] = (
    ParamSpec(
        key="occupied_heating_setpoint",
        pointer="/occupied_heating_setpoint",
        group="loop",
        kind="setting",
        label={"en": "Active setpoint", "fr": "Consigne active"},  # inv
        fields=_num_field("°C", lo=5, hi=35, step=0.5),
        vendor_code="OccupiedSetpoint",
        dp=171,
        writable="setpoint",
        write_key="/occupied_heating_setpoint",
        risk="comfort",
    ),
    ParamSpec(
        key="local_temperature",
        pointer="/local_temperature",
        group="loop",
        kind="live",
        label={"en": "Measured temperature", "fr": "Température mesurée"},  # inv (HA device class)
        fields=_num_field("°C"),
        vendor_code="temp_current",
        dp=24,
    ),
    ParamSpec(
        key="pi_heating_demand",
        pointer="/pi_heating_demand",
        group="loop",
        kind="live",
        label={"en": "Valve opening", "fr": "Ouverture de vanne"},
        fields=_num_field("%", lo=0, hi=100),
        vendor_code="pi_heating_demand",
        dp=170,
        label_src="sensor.valve_opening",
    ),
    ParamSpec(
        key="running_state",
        pointer="/running_state",
        group="state",
        kind="state",
        label={"en": "Heating state", "fr": "État de chauffe"},  # inv
        fields=_enum_field(
            {
                "heat": {"en": "Heating", "fr": "En chauffe"},  # inv
                "idle": {"en": "Idle", "fr": "Au repos"},  # inv
            }
        ),
        vendor_code="work_state",
        dp=3,
    ),
    ParamSpec(
        key="heat_required",
        pointer="/heat_required",
        group="state",
        kind="state",
        label={"en": "Heat required", "fr": "Demande de chauffe"},
        fields=_bool_field(
            {
                "true": {"en": "Yes", "fr": "Oui"},  # inv
                "false": {"en": "No", "fr": "Non"},
            },  # inv
        ),
        vendor_code="heat_supply_request",
        dp=162,
        label_src="binary_sensor.heat_required",
    ),
    ParamSpec(
        key="window_open",
        pointer="/window_open",
        group="state",
        kind="state",
        label={"en": "Window", "fr": "Fenêtre"},
        fields=_bool_field(
            {
                "true": {"en": "Open", "fr": "Ouverte"},  # inv
                "false": {"en": "Closed", "fr": "Fermée"},
            },  # inv
        ),
        vendor_code="window_state",
        dp=25,
        label_src="binary_sensor.window",
    ),
    ParamSpec(
        key="programming_operation_mode",
        pointer="/programming_operation_mode",
        group="state",
        kind="state",
        label={"en": "Programming mode", "fr": "Mode de programmation"},
        fields=_enum_field(
            {
                "setpoint": {"en": "Manual setpoint", "fr": "Consigne manuelle"},
                "schedule": {"en": "Schedule", "fr": "Programme"},
                "schedule_with_preheat": {
                    "en": "Schedule with preheat",
                    "fr": "Programme avec pré-chauffage",
                },
            }
        ),
        vendor_code="operation_mode",
        dp=172,
        label_src="sensor.programming_mode",
    ),
    ParamSpec(
        key="mode",
        pointer="/danfoss/mode",
        group="state",
        kind="state",
        label={"en": "Displayed mode", "fr": "Mode affiché"},  # inv
        fields=_enum_field(
            {
                "at_home": {"en": "Comfort", "fr": "Confort"},  # inv
                "leaving_home": {"en": "Setback", "fr": "Réduit"},  # inv
                "manual": {"en": "Manual", "fr": "Manuel"},  # inv
                "pause": {"en": "Pause", "fr": "Pause"},  # inv
                "holiday": {"en": "Holiday", "fr": "Vacances"},  # inv
                "holiday_sat": {"en": "Holiday (at home)", "fr": "Vacances (sur place)"},  # inv
            }
        ),
        vendor_code="mode",
        dp=2,
    ),
    ParamSpec(
        key="comfort_setpoint",
        pointer="/danfoss/setpoints/comfort",
        group="settings",
        kind="setting",
        label={"en": "Comfort setpoint", "fr": "Consigne confort"},
        fields=_num_field("°C", lo=5, hi=35, step=0.5),
        vendor_code="at_home_setting",
        dp=118,
        writable="none_closed",  # the bridge reads it but has no command to write it alone
        label_src="number.comfort_setpoint",
    ),
    ParamSpec(
        key="setback_setpoint",
        pointer="/danfoss/setpoints/setback",
        group="settings",
        kind="setting",
        label={"en": "Setback setpoint", "fr": "Consigne réduit"},
        fields=_num_field("°C", lo=5, hi=35, step=0.5),
        vendor_code="leaving_home_setting",
        dp=119,
        writable="none_closed",
        label_src="number.setback_setpoint",
    ),
    ParamSpec(
        key="max_heat_setpoint_limit",
        pointer="/max_heat_setpoint_limit",
        group="settings",
        kind="setting",
        label={"en": "Upper setpoint bound", "fr": "Borne haute de consigne"},
        fields=_num_field("°C", lo=20, hi=35, step=0.5),
        vendor_code="upper_temp",
        dp=18,
        writable="setting",
        write_key="/max_heat_setpoint_limit",
        risk="regulation",
        label_src="number.upper_bound",
    ),
    ParamSpec(
        key="min_heat_setpoint_limit",
        pointer="/min_heat_setpoint_limit",
        group="settings",
        kind="setting",
        label={"en": "Lower setpoint bound", "fr": "Borne basse de consigne"},
        fields=_num_field("°C", lo=5, hi=20, step=0.5),
        vendor_code="lower_temp",
        dp=27,
        writable="setting_min",  # no group route for DP 27 -> unproven when grouped
        write_key="/min_heat_setpoint_limit",
        risk="regulation",
        label_src="number.lower_bound",
    ),
    ParamSpec(
        key="keypad_lockout",
        pointer="/keypad_lockout",
        group="settings",
        kind="setting",
        label={"en": "Child lock", "fr": "Verrouillage enfant"},
        fields=_enum_field(
            {
                "lock": {"en": "Locked", "fr": "Verrouillé"},  # inv (values)
                "unlock": {"en": "Unlocked", "fr": "Déverrouillé"},  # inv (values)
            }
        ),
        vendor_code="child_lock",
        dp=30,
        writable="setting",
        write_key="/keypad_lockout",
        risk="comfort",
        label_src="switch.child_lock",
    ),
    ParamSpec(
        key="window_open_feature",
        pointer="/window_open_feature",
        group="settings",
        kind="setting",
        label={"en": "Open window detection", "fr": "Détection de fenêtre"},
        fields=_bool_field(
            {
                "true": {"en": "On", "fr": "Activée"},  # inv (values)
                "false": {"en": "Off", "fr": "Désactivée"},  # inv (values)
            }
        ),
        vendor_code="window_toggle",
        dp=116,
        writable="setting",
        write_key="/window_open_feature",
        risk="regulation",
        label_src="switch.window_detection",
    ),
    ParamSpec(
        key="mounted_mode_active",
        pointer="/mounted_mode_active",
        group="diagnostic",
        kind="diagnostic",
        label={"en": "Mounting mode", "fr": "Mode montage"},  # inv
        fields=_bool_field(
            {
                "true": {"en": "Active (not regulating)", "fr": "Actif (ne régule pas)"},  # inv
                "false": {"en": "Off", "fr": "Inactif"},  # inv
            }
        ),
        dp=149,
    ),
    ParamSpec(
        key="battery",
        pointer="/battery",
        group="diagnostic",
        kind="diagnostic",
        label={"en": "Battery", "fr": "Batterie"},  # inv (HA device class, no custom label)
        fields=_num_field("%", lo=0, hi=100),
        vendor_code="battery_percentage",
        dp=34,
    ),
)

# The six keys the loop draws and the ones to watch to judge it (état des lieux §2.2).
_WATCH_KEYS = (
    "running_state",
    "heat_required",
    "window_open",
    "programming_operation_mode",
    "mode",
    "mounted_mode_active",
)

GROUPS: tuple[dict[str, Any], ...] = (
    {"id": "room", "label": {"en": "Room", "fr": "Pièce"}},  # inv
    {"id": "loop", "label": {"en": "Control loop", "fr": "Boucle de régulation"}},  # inv
    {"id": "state", "label": {"en": "State", "fr": "État"}},  # inv
    {"id": "settings", "label": {"en": "Settings", "fr": "Réglages"}},  # inv
    {"id": "diagnostic", "label": {"en": "Diagnostics", "fr": "Diagnostic"}},  # inv
)

# French fault labels and severity are invented (the bridge's catalogue is English only, no severity
# — ``decode.FAULT_BITS``). English text is the bridge's own.
_FAULT_FR: dict[str, str] = {
    "E1": "défaut de la sonde de la carte supérieure",
    "E2": "défaut de la sonde de la carte latérale",
    "E3": "défaut de mémoire interne",
    "E4": "erreur matérielle inconnue",
    "E6": "moteur bloqué",
    "E8": "communication interne invalide",
    "E10": "horloge invalide",
    "E12": "erreur de communication radio",
    "E13": "codeur bloqué",
    "E14": "piles faibles",
    "E15": "piles très faibles (critique)",
}
_FAULT_SEVERITY: dict[str, str] = {"E8": "warning", "E12": "warning", "E14": "warning"}


def _fault_catalogue() -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for code, label_en, _action in FAULT_BITS.values():  # ordered by bit
        entry: dict[str, Any] = {
            "code": code,
            "severity": _FAULT_SEVERITY.get(code, "fault"),  # inv
            "label": {"en": label_en, "fr": _FAULT_FR.get(code, label_en)},  # fr inv
        }
        out.append(entry)
    return out


@dataclass
class _Fleet:
    """What the build needs about the polled fleet, resolved once."""

    base: str
    friendly: dict[str, str]
    gate: HeadSettingsGate
    cadence_s: float
    heads: list[DanfossDevice] = field(default_factory=list)
    head_ids: set[str] = field(default_factory=set)
    room_of: dict[str, RoomState] = field(default_factory=dict)  # head id -> its room
    sensors: dict[str, DanfossDevice] = field(default_factory=dict)  # sensor id -> device


def _friendly(fleet: _Fleet, dev: DanfossDevice) -> str:
    return fleet.friendly.get(dev.id) or clean_friendly_name(dev.name, dev.id)


def _parameter(
    fleet: _Fleet, dev: DanfossDevice, spec: ParamSpec, *, grouped: bool, room: RoomState | None
) -> dict[str, Any]:
    friendly = _friendly(fleet, dev)
    out: dict[str, Any] = {
        "name": spec.key,
        "vendor_codes": _vendor_codes(spec.vendor_code),
        "device": dev.id,
        "regulation": dev.id,
        "group": spec.group,
        "label": dict(spec.label),
        "kind": spec.kind,
        "read": {"topic": f"{fleet.base}/{friendly}", "key": spec.pointer, "max_age_s": None},
    }
    if spec.dp is not None:
        out["address"] = {"dp": spec.dp}
    if spec.kind == "setting":
        state, keep_write, scoped = _write_state_cached(fleet, spec, dev, grouped=grouped)
        out["write_state"] = state
        if keep_write and spec.write_key is not None:
            write: dict[str, Any] = {
                "topic": f"{fleet.base}/{friendly}/set",
                "key": spec.write_key,
                "mqtt_level": access_level(spec.writable),
            }
            if spec.risk is not None:
                write["risk"] = spec.risk
            write["confirm_required"] = False  # the bridge asks for no confirmation
            if scoped and room is not None:
                write["target"] = _room_device_id(room.group_id)
                siblings = [m for m in room.members if m != dev.id and m in fleet.head_ids]
                if siblings:
                    write["scope"] = "siblings"
                    write["siblings"] = siblings
            out["write"] = write
    out["fields"] = [dict(f) for f in spec.fields]
    return out


def _write_state_cached(
    fleet: _Fleet, spec: ParamSpec, dev: DanfossDevice, *, grouped: bool
) -> tuple[str, bool, bool]:
    """Resolve ``_write_state`` with the fleet's gate (``_write_state`` itself stays table-only)."""
    verified = dev.product_id in WRITE_VERIFIED_PRODUCTS
    gate_open = fleet.gate.open_for(dev.id)
    if spec.writable == "none_closed":
        return "closed_here", False, False
    if spec.writable == "setpoint":
        if grouped and verified:
            return "open", True, True
        if grouped:
            return "closed_here", True, True
        return "closed_here", True, False
    if spec.writable == "setting":
        if verified and gate_open:
            return "open", True, grouped
        return "closed_here", True, grouped
    if spec.writable == "setting_min":
        if grouped:
            return "unproven", False, False
        if verified and gate_open:
            return "open", True, False
        if verified:
            return "closed_here", True, False
        return "unproven", False, False
    return "", False, False


def _room_params(fleet: _Fleet, room: RoomState) -> dict[str, dict[str, Any]]:
    """Temperature / heating / online of a room, read from ``bridge/rooms_by_id`` by key."""
    rid = _room_device_id(room.group_id)
    topic = f"{fleet.base}/{ROOMS_BY_ID_TOPIC}"
    base = {"device": rid, "group": "room"}

    def read(leaf: str) -> dict[str, Any]:
        return {"topic": topic, "key": pointer(rid, leaf), "max_age_s": None}

    return {
        f"{rid}/temperature": {
            "name": "temperature",
            "vendor_codes": [],
            **base,
            "label": {
                "en": "Room temperature (mean of the heads)",
                "fr": "Température de la pièce (moyenne des têtes)",
            },  # inv
            "kind": "live",
            "read": read("temperature"),
            "fields": _num_field("°C"),
        },
        f"{rid}/heating": {
            "name": "heating",
            "vendor_codes": [],
            **base,
            "label": {"en": "Room heating", "fr": "Pièce en chauffe"},  # inv
            "kind": "state",
            "read": read("heating"),
            "fields": _bool_field(
                {
                    "true": {
                        "en": "At least one head heats",
                        "fr": "Au moins une tête chauffe",
                    },  # inv
                    "false": {"en": "No head heats", "fr": "Aucune tête ne chauffe"},  # inv
                }
            ),
        },
        f"{rid}/online": {
            "name": "online",
            "vendor_codes": [],
            **base,
            "label": {"en": "Room online", "fr": "Pièce en ligne"},  # inv
            "kind": "diagnostic",
            "read": read("online"),
            "fields": _bool_field(
                {
                    "true": {
                        "en": "At least one head online",
                        "fr": "Au moins une tête en ligne",
                    },  # inv
                    "false": {"en": "No head online", "fr": "Aucune tête en ligne"},  # inv
                }
            ),
        },
    }


def _sensor_param(fleet: _Fleet, sensor: DanfossDevice) -> dict[str, Any]:
    friendly = _friendly(fleet, sensor)
    return {
        "name": "temperature",
        "vendor_codes": _vendor_codes("temp_current"),
        "address": {"dp": 1},
        "device": sensor.id,
        "group": "state",
        "label": {"en": "Room sensor temperature", "fr": "Température de la sonde de pièce"},  # inv
        "kind": "live",
        "read": {"topic": f"{fleet.base}/{friendly}", "key": "/temperature", "max_age_s": None},
        "fields": _num_field("°C"),
    }


def build_descriptor(
    devices: list[DanfossDevice],
    rooms: list[RoomState],
    *,
    base_topic: str,
    friendly_of: dict[str, str],
    gate: HeadSettingsGate | None = None,
    cadence_s: float = 60,
    version_override: str | None = None,
) -> dict[str, Any]:
    """Build the regulation descriptor for the current fleet. Pure: no I/O, no write.

    ``devices``: the polled ``DanfossDevice`` fleet. ``rooms``: the aggregated rooms (Tuya groups),
    the *last known* set — never ``None`` (a transient group-read failure must not drop every head
    to "isolated"). ``friendly_of``: dev id -> the unique topic name the daemon fixed. ``gate``: the
    head-settings gate (structure only). ``cadence_s``: the poll period (``read.cadence_s`` of the
    loop). Conformance level 1 (see the module docstring for what is left out on purpose).
    """
    base = base_topic.rstrip("/") or BRIDGE_NAME
    fleet = _Fleet(
        base=base, friendly=dict(friendly_of), gate=gate or HeadSettingsGate(), cadence_s=cadence_s
    )
    fleet.heads = [d for d in devices if d.is_head]
    fleet.head_ids = {d.id for d in fleet.heads}
    for rm in rooms:
        for member in rm.members:
            if member in fleet.head_ids:
                fleet.room_of[member] = rm
    by_id = {d.id: d for d in devices}

    devices_out: dict[str, dict[str, Any]] = {}
    regulations: list[dict[str, Any]] = []
    parameters: dict[str, dict[str, Any]] = {}
    faults: list[dict[str, Any]] = []
    rooms_described: set[str] = set()

    for head in fleet.heads:
        room = fleet.room_of.get(head.id)
        grouped = room is not None
        friendly = _friendly(fleet, head)
        bus: dict[str, Any] = {"channel": "cloud", "product_id": head.product_id}
        if head.mesh_id:
            bus["gateway"] = head.mesh_id
        if room is not None:
            bus["room"] = _room_device_id(room.group_id)
        label = (
            {lang: head.name for lang in LANGUAGES}
            if head.name
            else {"en": "Radiator thermostat", "fr": "Tête"}
        )
        devices_out[head.id] = {
            "id": head.id,
            "label": dict(label),
            "model": HEAD_MODEL,
            "vendor": "Danfoss",
            "bus": bus,
        }

        param_keys: list[str] = []
        for spec in HEAD_PARAMS:
            pkey = f"{head.id}/{spec.key}"
            parameters[pkey] = _parameter(fleet, head, spec, grouped=grouped, room=room)
            param_keys.append(pkey)

        # The room device and its sensor join the document the first time a head needs them.
        if room is not None and room.group_id not in rooms_described:
            rooms_described.add(room.group_id)
            rid = _room_device_id(room.group_id)
            devices_out[rid] = {
                "id": rid,
                "label": {lang: (room.name or rid) for lang in LANGUAGES},  # inv (site name)
                "bus": {"channel": "cloud", "group": room.group_id},
            }
            parameters.update(_room_params(fleet, room))
            sensor = by_id.get(room.sensor) if room.sensor else None
            if sensor is not None and sensor.is_sensor:
                fleet.sensors[sensor.id] = sensor

        watch: list[str] = [f"{head.id}/{k}" for k in _WATCH_KEYS]
        if room is not None:
            sensor = by_id.get(room.sensor) if room.sensor else None
            if sensor is not None and sensor.is_sensor:
                watch.append(f"{sensor.id}/temperature")
            watch.append(f"{_room_device_id(room.group_id)}/temperature")

        faults.append(
            {
                "id": f"{head.id}/faults",
                "device": head.id,
                "catalogue_ref": HEAD_MODEL,
                "active": {"topic": f"{base}/{friendly}", "key": "/danfoss/faults"},
            }
        )
        regulations.append(
            {
                "id": head.id,
                "device": head.id,
                "kind": "room",
                "label": dict(label),
                "loop": {
                    "setpoint": f"{head.id}/occupied_heating_setpoint",
                    "setpoint_setting": f"{head.id}/occupied_heating_setpoint",
                    "measured": f"{head.id}/local_temperature",
                    # tour 4: a list of role entries; a head modulates its valve opening.
                    "actuators": [
                        {"role": "modulation", "parameter": f"{head.id}/pi_heating_demand"}
                    ],
                },
                "cadence_s": cadence_s,
                "watch": watch,
                "parameters": param_keys,
                "programs": [],  # level 1: the schedule is not on a retained topic yet (step 6)
                "faults": [f"{head.id}/faults"],
            }
        )

    # The described rooms' sensors become devices + a temperature parameter.
    for sensor in fleet.sensors.values():
        sroom = next((r for r in rooms if r.sensor == sensor.id), None)
        devices_out[sensor.id] = {
            "id": sensor.id,
            "label": {lang: (sensor.name or sensor.id) for lang in LANGUAGES},  # inv (site name)
            "model": SENSOR_MODEL,
            "vendor": "Danfoss",
            "bus": {
                "channel": "cloud",
                **({"room": _room_device_id(sroom.group_id)} if sroom else {}),
            },
        }
        parameters[f"{sensor.id}/temperature"] = _sensor_param(fleet, sensor)

    bridge = {
        "name": BRIDGE_NAME,
        "version": bridge_version(version_override),
        "access_levels": "advisory",
    }
    out: dict[str, Any] = {
        "schema": SCHEMA,
        "bridge": bridge,
        "languages": list(LANGUAGES),
        "devices": list(devices_out.values()),
        "regulations": regulations,
        "parameters": parameters,
        "groups": [dict(g) for g in GROUPS],
    }
    if faults:
        out["faults"] = faults
        out["fault_catalogues"] = {HEAD_MODEL: _fault_catalogue()}
    return out


def build_info(
    devices: list[DanfossDevice], rooms: list[RoomState], *, version_override: str | None = None
) -> dict[str, Any]:
    """The small, structural ``bridge/info`` document: schema, bridge identity, device counts.

    No value of the moment (so the retained document is stable between structure changes). This is
    the ``bridge/info`` the descriptor's transport section points at; it is not Zigbee2MQTT's.
    """
    heads = sum(1 for d in devices if d.is_head)
    sensors = sum(1 for d in devices if d.is_sensor)
    relays = sum(1 for d in devices if d.is_relay)
    return {
        "schema": SCHEMA,
        "bridge": {"name": BRIDGE_NAME, "version": bridge_version(version_override)},
        "devices": {"heads": heads, "sensors": sensors, "relays": relays, "rooms": len(rooms)},
    }


def rooms_by_id(rooms: list[RoomState]) -> dict[str, dict[str, Any]]:
    """``bridge/rooms_by_id``: the rooms as an object keyed by ``room-<group_id>`` (not the array
    ``bridge/rooms`` keeps for the integration). The three values the descriptor points at —
    ``temperature``, ``heating``, ``online`` — plus the identity fields, for parity with
    ``bridge/rooms``. Published beside ``bridge/rooms``, which is left unchanged."""
    out: dict[str, dict[str, Any]] = {}
    for room in rooms:
        out[_room_device_id(room.group_id)] = {
            "group_id": room.group_id,
            "name": room.name,
            "pid": room.pid,
            "home_id": room.home_gid,
            "members": list(room.members),
            "head_count": room.head_count,
            "online": room.online,
            "temperature": room.temperature,
            "setpoint": room.setpoint,
            "setpoints": dict(room.setpoints),
            "mode": room.mode,
            "heating": room.heating,
            "preheating": room.preheating,
            "sensor": room.sensor,
        }
    return out


__all__ = [
    "BRIDGE_NAME",
    "DESCRIPTOR_TOPIC",
    "INFO_TOPIC",
    "ROOMS_BY_ID_TOPIC",
    "SCHEMA",
    "USER_LEVEL_WRITES",
    "access_level",
    "build_descriptor",
    "build_info",
    "bridge_version",
    "rooms_by_id",
]
