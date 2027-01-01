"""Standalone ``danfoss2mqtt`` bridge daemon & CLI (Batch 2.6 + Step 3).

Zero Home Assistant dependency: connects ``pydanfoss_cloud`` (``DanfossDevice`` fleet + rooms) to a
standard Mosquitto MQTT broker (via ``paho-mqtt``) and speaks the Zigbee2MQTT dialect defined in
``api/z2m_contract.py``.

Can run as:
- a standalone CLI process (``danfoss2mqtt`` console script in ``pyproject.toml``),
- a Docker container / Home Assistant Add-on (``addons/danfoss2mqtt/``) alongside ``ebusd`` and
  ``zigbee2mqtt``,
- or embedded in tests using an injected ``MqttTransport`` double (no network).
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import logging
import os
import signal
import threading
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Protocol

from .bridge_health import (
    CLOUD_TOPIC,
    REASON_CLOUD,
    START_RETRIES,
    FleetMemory,
    ReadHealth,
    failure_reason,
    stale_after,
)
from .client import (
    CloudAuthError,
    CloudClient,
    CloudError,
    CloudWriteError,
    ScheduleValidationError,
    UnknownTargetError,
)
from .cloud_dp199 import (
    PUSHED_DP_TTL_S,
    HeadOverlay,
    decode_dp199,
    decode_pushed_dps,
    decode_pushed_sensor_dps,
)
from .const import (
    ICON_PRODUCTS,
    MODE_GROUP_SETPOINT_DP,
    SETPOINT_MAX,
    SETPOINT_MIN,
    SETPOINT_STEP,
    WRITE_VERIFIED_PRODUCTS,
)
from .decode import DanfossDevice, apply_dps_overlay
from .descriptor import (
    DESCRIPTOR_TOPIC,
    INFO_TOPIC,
    ROOMS_BY_ID_TOPIC,
    build_descriptor,
    build_info,
    rooms_by_id,
)
from .firmware import DEFAULT_FIRMWARE_INTERVAL, FirmwareTracker, async_run_firmware
from .head_schedule import DEFAULT_AUDIT_INTERVAL, async_run_audit
from .head_settings import (
    SETTING_KEYS,
    HeadSettingsGate,
    allowed_setting_keys,
    setting_dps,
)
from .install_material import app_sign_key, derive_ch_key, generate_device_id
from .keys import async_fetch_gateway_keys
from .mqtt_client import (
    STATE_REFUSED,
    CloudMqttLink,
    GatewayRef,
    MqttCredentials,
    _new_paho_client,
    build_credentials,
)
from .relay_links import (
    ROOM_LINK_KEY,
    RelayLinksGate,
    check_room_link,
    link_confirmed,
    parse_room_link,
)
from .rooms import Room, RoomState, aggregate_room, attach_room_sensors, isolated_head_sensors
from .sensor_rooms import (
    SENSOR_ROOM_KEY,
    SensorRooms,
    SensorRoomsGate,
    write_sensor_room,
)
from .session_store import load_session, save_session
from .writes import encode_setpoint
from .z2m_contract import clean_friendly_name, encode_z2m_descriptor, encode_z2m_state

_LOGGER = logging.getLogger(__name__)

AVAIL_ONLINE = "online"
AVAIL_OFFLINE = "offline"
DEFAULT_POLL_INTERVAL = 60


class MqttTransport(Protocol):
    """Minimal MQTT client interface (implemented by paho-mqtt wrapper or test double)."""

    def publish(self, topic: str, payload: str, *, retain: bool = False) -> None: ...

    def subscribe(self, topic: str, callback: Callable[[str, str], None]) -> None: ...


@dataclass(frozen=True)
class BridgeConfig:
    """Runtime configuration for the standalone ``danfoss2mqtt`` bridge."""

    mqtt_host: str = "localhost"
    mqtt_port: int = 1883
    mqtt_username: str | None = None
    mqtt_password: str | None = None
    mqtt_tls: bool = False
    base_topic: str = "danfoss2mqtt"
    client_id: str = "danfoss2mqtt"
    # Optional Danfoss Cloud credentials (required for live polling, omitted for --dry-run).
    username: str | None = None
    password: str | None = None
    country_code: str = "33"
    region: str = "eu"
    sign_key: str | None = None
    device_id: str | None = None
    ch_key: str | None = None
    poll_interval: int = DEFAULT_POLL_INTERVAL
    # Open a LISTEN-ONLY Tuya cloud-MQTT link so DP 199 pushes feed the heads' read-state overlay
    # (``cloud_dp199``). OFF by default: it opens a second connection to the user's real Tuya
    # account, and the live path is not yet validated on real hardware. Never publishes.
    cloud_mqtt_listen: bool = False
    # Write head settings (child lock, window detection, bounds) on proven channels: the room's
    # group publish for a grouped head, cloud MQTT for an isolated one (``head_settings``). OFF by
    # default; with ``head_settings_trial_head`` set, only that head (device id) is written — the
    # supervised first write. Opening it also turns the cloud-MQTT link into a publishing one.
    head_settings_writes: bool = False
    head_settings_trial_head: str | None = None
    # Link / unlink a room to a boiler relay (``room_link`` on the relay's ``/set``,
    # ``relay_links``). It changes the boiler's heat demand: OFF by default; with
    # ``relay_links_trial_relay`` set, only that relay (device id) is written — the supervised
    # first write.
    relay_links_writes: bool = False
    relay_links_trial_relay: str | None = None
    # Put a room sensor in a Tuya room / take it out (``sensor_room`` on the sensor's ``/set``,
    # ``sensor_rooms``). It changes what the room's heads regulate on: OFF by default; with
    # ``sensor_rooms_trial_sensor`` set, only that sensor (device id) is written — the supervised
    # first write.
    sensor_rooms_writes: bool = False
    sensor_rooms_trial_sensor: str | None = None
    # Private state directory (next to ``device_id``). When set, the cloud session is kept in
    # ``state_dir/session.json`` (0600) and reused after a restart, so a restart does not log in to
    # the Danfoss account again (each full login makes the Danfoss app notify the owner's phone).
    state_dir: Path | None = None
    # Name the cloud shows in that notice ("A(n) <label> mobile phone has just logged in").
    device_label: str = "danfoss2mqtt"
    # Head <-> cloud schedule audit (``bridge/head_schedules``, ``head_schedule``): read ONE head's
    # weekly schedule through the local tunnel every ``head_schedule_interval`` seconds,
    # read-only. OFF by default: it adds tunnel traffic on the user's gateways and needs the
    # ``local`` extra (tinytuya); without it the audit publishes nothing.
    head_schedule_audit: bool = False
    head_schedule_interval: int = DEFAULT_AUDIT_INTERVAL
    # Firmware tracking (``firmware``, read only): every ``firmware_interval`` seconds, three
    # reads per gateway (never one per head), plus the message center's firmware messages every
    # 30 min. Publishes ``bridge/gateways``, ``software_build_id`` in ``bridge/devices`` and a
    # ``firmware_changed`` ``bridge/event``; the last versions seen are kept in ``state_dir``.
    # 0 (or less) = off: no request, no topic. A non-zero value under an hour is raised to one.
    firmware_interval: int = DEFAULT_FIRMWARE_INTERVAL

    @property
    def has_cloud_credentials(self) -> bool:
        return bool(self.username and self.password and self.sign_key and self.ch_key)


def ensure_device_id(state_dir: Path) -> str:
    """Return a stable 44-hex ``device_id`` persisted in ``state_dir/device_id`` (0600)."""
    id_file = state_dir / "device_id"
    if id_file.is_file():
        existing = id_file.read_text(encoding="utf-8").strip()
        if existing:
            return existing
    state_dir.mkdir(parents=True, exist_ok=True)
    generated = generate_device_id()
    id_file.write_text(f"{generated}\n", encoding="utf-8")
    with contextlib.suppress(OSError):
        id_file.chmod(0o600)
    return generated


def _topic_matches(pattern: str, topic: str) -> bool:
    """Simple MQTT wildcard matcher supporting ``+`` and ``#`` (fallback when paho is mocked)."""
    p_parts = pattern.split("/")
    t_parts = topic.split("/")
    for i, part in enumerate(p_parts):
        if part == "#":
            return True
        if i >= len(t_parts):
            return False
        if part != "+" and part != t_parts[i]:
            return False
    return len(p_parts) == len(t_parts)


class PahoMqttTransport:
    """``paho-mqtt`` implementation of ``MqttTransport`` for Mosquitto brokers.

    Supports paho-mqtt 1.6.x and 2.x (via ``_new_paho_client``), sets a Last Will & Testament on
    ``<base_topic>/bridge/state`` = ``offline`` before connecting, and automatically re-subscribes
    to all registered topic filters after any broker reconnect.
    """

    def __init__(
        self,
        host: str,
        port: int = 1883,
        *,
        base_topic: str = "danfoss2mqtt",
        username: str | None = None,
        password: str | None = None,
        tls: bool = False,
        client_id: str = "danfoss2mqtt",
        paho_module: Any | None = None,
    ) -> None:
        self._host = host
        self._port = port
        self._base = base_topic.rstrip("/") or "danfoss2mqtt"
        self._username = username
        self._password = password
        self._tls = tls
        self._client_id = client_id
        self._paho_module = paho_module
        self._client: Any | None = None
        self._connected = False
        self._lock = threading.Lock()
        self._subscriptions: list[tuple[str, Callable[[str, str], None]]] = []
        # Last ``bridge/state`` published: the broker replaces it by the last will when the
        # connection drops, so it is sent again on reconnection.
        self._last_state: str | None = None

    @property
    def connected(self) -> bool:
        return self._connected

    def connect(self, keepalive: int = 60) -> None:
        """Open the MQTT connection and start paho's background network loop."""
        mqtt = self._paho_module
        if mqtt is None:
            import paho.mqtt.client as paho_mqtt

            mqtt = paho_mqtt
            self._paho_module = mqtt

        client = _new_paho_client(mqtt, self._client_id)
        if self._username:
            client.username_pw_set(self._username, self._password)
        if self._tls:
            client.tls_set()
        client.will_set(f"{self._base}/bridge/state", AVAIL_OFFLINE, qos=1, retain=True)
        if hasattr(client, "reconnect_delay_set"):
            client.reconnect_delay_set(min_delay=2, max_delay=60)
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message
        self._client = client
        client.connect(self._host, self._port, keepalive=keepalive)
        client.loop_start()

    def disconnect(self) -> None:
        """Stop the background loop and close the MQTT connection cleanly."""
        client = self._client
        if client is None:
            return
        try:
            client.loop_stop()
        finally:
            try:
                client.disconnect()
            finally:
                self._connected = False
                self._client = None

    def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
        client = self._client
        if client is None:
            raise RuntimeError("PahoMqttTransport is not connected")
        if topic == f"{self._base}/bridge/state":
            self._last_state = payload
        client.publish(topic, payload, qos=1 if retain else 0, retain=retain)

    def subscribe(self, topic: str, callback: Callable[[str, str], None]) -> None:
        with self._lock:
            self._subscriptions.append((topic, callback))
            client = self._client
            connected = self._connected
        if client is not None and connected:
            client.subscribe(topic, qos=1)

    def _on_connect(self, client: Any, _userdata: Any, _flags: Any, rc: int) -> None:
        if rc != 0:
            _LOGGER.warning("danfoss2mqtt: broker refused connection (rc=%s)", rc)
            return
        self._connected = True
        with self._lock:
            topics = [topic for topic, _ in self._subscriptions]
        for topic in topics:
            client.subscribe(topic, qos=1)
        if self._last_state is not None:
            client.publish(f"{self._base}/bridge/state", self._last_state, qos=1, retain=True)
        _LOGGER.info("danfoss2mqtt: connected to Mosquitto %s:%d", self._host, self._port)

    def _on_disconnect(self, _client: Any, _userdata: Any, rc: int) -> None:
        self._connected = False
        if rc != 0:
            _LOGGER.warning("danfoss2mqtt: unexpected broker disconnect (rc=%s)", rc)

    def _on_message(self, _client: Any, _userdata: Any, msg: Any) -> None:
        topic = str(getattr(msg, "topic", ""))
        raw = getattr(msg, "payload", b"")
        text = (
            raw.decode("utf-8", errors="replace")
            if isinstance(raw, (bytes, bytearray))
            else str(raw)
        )
        matcher = getattr(self._paho_module, "topic_matches_sub", _topic_matches)
        with self._lock:
            callbacks = [cb for sub, cb in self._subscriptions if matcher(sub, topic)]
        for cb in callbacks:
            try:
                cb(topic, text)
            except Exception:  # noqa: BLE001
                _LOGGER.exception("danfoss2mqtt: callback error on topic %s", topic)


class StandaloneDanfoss2MqttDaemon:
    """Pure-Python ``danfoss2mqtt`` bridge daemon with no Home Assistant dependency."""

    def __init__(
        self,
        transport: MqttTransport,
        base_topic: str = "danfoss2mqtt",
        *,
        on_device_set: Callable[[DanfossDevice, dict[str, Any]], None] | None = None,
        on_bridge_request: Callable[[str, dict[str, Any]], dict[str, Any] | None] | None = None,
    ) -> None:
        self._transport = transport
        self._base = base_topic.rstrip("/") or "danfoss2mqtt"
        self._on_device_set = on_device_set
        self._on_bridge_request = on_bridge_request
        self._devices: dict[str, DanfossDevice] = {}
        self._by_friendly: dict[str, DanfossDevice] = {}
        # dev.id -> its unique friendly name (topic segment), fixed by the last ``publish_fleet``.
        self._friendly_of: dict[str, str] = {}
        self._by_node: dict[str, DanfossDevice] = {}
        self._local_attrs: dict[str, dict[str, Any]] = {}
        # Cloud-MQTT overlay, keyed by dev.id. Opportunistic reads decoded from the push
        # (``cloud_dp199``), layered on top of the HTTP poll baseline and the local-tunnel attrs.
        self._cloud_overlay: dict[str, HeadOverlay] = {}
        # Last device given to ``publish_device``, WITHOUT the overlay: the base a push is laid on,
        # so that an overlay value forgotten since does not come back through the base.
        self._bare: dict[str, DanfossDevice] = {}
        # Freshness: when each device was last read from the list, and last heard on cloud MQTT
        # (monotonic). With ``stale_after_s`` set (the run loop does), a device neither read nor
        # heard for that long is published offline. ``_shown_online`` is what was last published.
        self.stale_after_s: float | None = None
        self._read_at: dict[str, float] = {}
        self._heard_at: dict[str, float] = {}
        self._shown_online: dict[str, bool] = {}
        self.listener_logged_in = False  # the listener's own login was done (one per run)
        self.last_push_at: float | None = None  # epoch of the last report used, any head
        # Devices the last read did not return, published as last known.
        self._kept: frozenset[str] = frozenset()
        # What each room last showed, to republish ``bridge/rooms`` on a push only if it changed.
        self._room_shown: dict[str, tuple[Any, ...]] = {}
        self._rooms_sent: str | None = None
        # Pushes arrive on the cloud-MQTT thread while the poll publishes from the event loop.
        self._publish_lock = threading.RLock()
        # Head settings: closed by default (``head_settings``). ``write_link`` is the publishing
        # cloud-MQTT link (None when there is none: isolated heads then accept no setting), and
        # ``_grouped`` the heads that belong to a room, from the last ``bridge/rooms`` build.
        self.head_settings_gate = HeadSettingsGate()
        self.write_link: CloudMqttLink | None = None
        self._grouped: set[str] = set()
        # Relay room linkage writes: closed by default (``relay_links``). ``_relay_rooms`` is the
        # last linkage published on ``bridge/relays``: a relay is only offered ``room_link`` once
        # its rooms are known (the Companion lists them before it can change one).
        self.relay_links_gate = RelayLinksGate()
        self._relay_rooms: dict[str, list[dict[str, Any]]] = {}
        # Isolated head -> its Tuya room's sensor (``isolated_head_sensors``), last known.
        self._head_sensors: dict[str, str] = {}
        # Head -> its Tuya room id (``DeviceRooms``), last known: published as ``danfoss.room_id``
        # so a reader can find the heads of a room ``bridge/relays`` lists, grouped or isolated.
        self._head_rooms: dict[str, str] = {}
        # Sensor room writes: closed by default (``sensor_rooms``). ``_sensor_rooms`` is the last
        # ``bridge/sensor_rooms`` payload: a sensor is only offered ``sensor_room`` once its room
        # and its home's rooms are known.
        self.sensor_rooms_gate = SensorRoomsGate()
        self._sensor_rooms: dict[str, dict[str, Any]] = {}
        # Descriptor (``bridge/descriptor``) and ``bridge/info``: the structure, republished only
        # when it changes. ``poll_interval`` feeds ``read.cadence_s`` of the loop; the run loop sets
        # it from the config. ``_last_rooms`` keeps the last good rooms so a failed group read does
        # not drop every head to "isolated" in the retained document.
        self.poll_interval: float = DEFAULT_POLL_INTERVAL
        self._last_rooms: list[RoomState] = []
        self._last_descriptor: dict[str, Any] | None = None
        self._last_info: dict[str, Any] | None = None
        self._descriptor_cleared = False
        # Firmware tracking (``firmware``): None when off. ``_last_gateways`` is the last
        # ``bridge/gateways`` payload sent, so the main loop republishes it only on a change.
        self.firmware: FirmwareTracker | None = None
        self._last_gateways: str | None = None

    @property
    def base_topic(self) -> str:
        return self._base

    def is_grouped(self, dev: DanfossDevice) -> bool:
        """True if ``dev`` belongs to a room (from the last rooms build)."""
        return dev.id in self._grouped

    def room_members(self, group_id: str) -> tuple[str, ...]:
        """Heads of a room, from the last rooms build (empty if unknown)."""
        return next((r.members for r in self._last_rooms if r.group_id == group_id), ())

    def mqtt_ready(self, dev: DanfossDevice) -> bool:
        """True if the publishing cloud-MQTT link can reach ``dev``'s gateway right now."""
        link = self.write_link
        return bool(link and dev.node_id and dev.mesh_id and link.can_publish(dev.mesh_id))

    def allowed_setting_keys(self, dev: DanfossDevice) -> frozenset[str]:
        """Setting keys ``dev`` accepts on ``/set`` right now (``head_settings``)."""
        return allowed_setting_keys(
            dev,
            gate=self.head_settings_gate,
            grouped=self.is_grouped(dev),
            mqtt_ready=self.mqtt_ready(dev),
        )

    def set_keys_for(self, dev: DanfossDevice) -> list[str]:
        """``/set`` keys ``dev`` accepts, advertised in ``bridge/devices`` (``danfoss.set_keys``).

        The Companion opens a control only for an advertised key, so a setting the bridge cannot
        write right now (gate closed, no proven channel) shows as unavailable, never as a switch
        that silently does nothing.
        """
        return sorted({"occupied_heating_setpoint"} | self.allowed_setting_keys(dev))

    def relay_set_keys_for(self, dev: DanfossDevice) -> list[str]:
        """``/set`` keys a boiler relay accepts right now, advertised as ``danfoss.set_keys``.

        ``room_link`` while the relay linkage gate is open for it and its rooms are known; else
        nothing (the relay's own on/off is server-driven, never written).
        """
        if self.relay_links_gate.open_for(dev.id) and dev.id in self._relay_rooms:
            return [ROOM_LINK_KEY]
        return []

    def sensor_set_keys_for(self, dev: DanfossDevice) -> list[str]:
        """``/set`` keys a room sensor accepts right now, advertised as ``danfoss.set_keys``.

        ``sensor_room`` while the sensor room gate is open for it and its entry is known on
        ``bridge/sensor_rooms``; else nothing (a sensor only measures).
        """
        if self.sensor_rooms_gate.open_for(dev.id) and dev.id in self._sensor_rooms:
            return [SENSOR_ROOM_KEY]
        return []

    def publish_sensor_rooms(
        self, sensor_rooms: dict[str, dict[str, Any]], *, kept: frozenset[str] | None = None
    ) -> None:
        """Publish ``bridge/sensor_rooms`` (retained) and keep it as the known sensor rooms.

        ``kept`` names the sensors this read did not return (by default, those of the last read):
        their last entry is kept.
        """
        if kept is None:
            kept = self._kept
        self._kept = kept
        sensor_rooms = {
            **{sid: entry for sid, entry in self._sensor_rooms.items() if sid in kept},
            **sensor_rooms,
        }
        self._sensor_rooms = {sid: dict(entry) for sid, entry in sensor_rooms.items()}
        self._transport.publish(
            f"{self._base}/bridge/sensor_rooms",
            json.dumps(sensor_rooms),
            retain=True,
        )

    def publish_relays(self, relays: dict[str, list[dict[str, Any]]]) -> None:
        """Publish ``bridge/relays`` (retained) and keep it as the known linkage."""
        self._relay_rooms = {rid: list(rooms) for rid, rooms in relays.items()}
        self._transport.publish(
            f"{self._base}/bridge/relays",
            json.dumps(relays),
            retain=True,
        )

    def publish_gateways(self, devices: list[DanfossDevice] | None = None) -> None:
        """Publish ``bridge/gateways`` (retained) when firmware tracking is on and it changed.

        Built from the firmware memory and the fleet's gateways (name, online): the main poll
        refreshes ``online`` every cycle with no extra request.
        """
        if self.firmware is None:
            return
        fleet = list(self._devices.values()) if devices is None else devices
        payload = json.dumps(self.firmware.gateways_payload(fleet), sort_keys=True)
        if payload == self._last_gateways:
            return
        self._transport.publish(f"{self._base}/bridge/gateways", payload, retain=True)
        self._last_gateways = payload  # only once sent, so a failed publish is retried

    def publish_event(self, event: dict[str, Any]) -> None:
        """Publish one ``bridge/event`` (NOT retained: an event, not a state)."""
        self._transport.publish(f"{self._base}/bridge/event", json.dumps(event), retain=False)

    def start(self, *, announce: bool = True) -> None:
        """Announce bridge online and subscribe to ``+/set`` and ``bridge/request/+``.

        ``announce=False`` leaves ``bridge/state`` to ``announce_online``: until a first read, the
        states retained on the broker are those of an earlier run.
        """
        if announce:
            self.announce_online()
        self._transport.subscribe(f"{self._base}/+/set", self._handle_set)
        self._transport.subscribe(f"{self._base}/bridge/request/+", self._handle_bridge_request)

    def announce_online(self) -> None:
        """Publish ``bridge/state`` online (retained)."""
        self._transport.publish(f"{self._base}/bridge/state", AVAIL_ONLINE, retain=True)

    def stop(self) -> None:
        """Mark bridge offline on clean shutdown."""
        self._transport.publish(f"{self._base}/bridge/state", AVAIL_OFFLINE, retain=True)

    def publish_fleet(
        self,
        devices: list[DanfossDevice],
        rooms: list[RoomState] | None = None,
        local_attrs: dict[str, dict[str, Any]] | None = None,
        holidays: dict[str, Any] | None = None,
        device_home: dict[str, str] | None = None,
        relays: dict[str, list[dict[str, Any]]] | None = None,
        head_sensors: dict[str, str] | None = None,
        device_rooms: dict[str, str] | None = None,
        kept: frozenset[str] = frozenset(),
    ) -> None:
        """Publish ``bridge/devices``, ``bridge/rooms``, ``bridge/holidays``, ``bridge/relays`` and
        all device states.

        All these topics are retained. ``rooms``/``holidays``/``relays`` left as ``None`` leave the
        matching topic untouched this cycle (its retained value stands); an empty list/dict is
        published as such so the topic appears on the broker.

        ``relays`` maps a boiler relay's device id to the rooms eligible to drive it,
        ``[{"room_id", "name", "linked"}]`` (the relay's own on/off is on its device topic).

        ``head_sensors`` maps an isolated head (in no schedule group) to the room sensor of its Tuya
        room (``isolated_head_sensors``), published as ``danfoss.room_sensor`` on the head's entry.
        ``None`` keeps the last known map (like ``rooms``): one failed group read does not drop it.

        ``device_rooms`` maps a device to its Tuya room id (``DeviceRooms``), published as
        ``danfoss.room_id`` on each head's entry (read only; ``None`` or ``{}`` keeps the last map).

        ``kept`` names the devices of ``devices`` that this read did NOT return (``FleetMemory``):
        they are published as last known, and what was known of their rooms and links is kept too.
        """
        with self._publish_lock:
            self._publish_fleet(
                devices,
                rooms=rooms,
                local_attrs=local_attrs,
                holidays=holidays,
                device_home=device_home,
                relays=relays,
                head_sensors=head_sensors,
                device_rooms=device_rooms,
                kept=kept,
            )

    def _publish_fleet(
        self,
        devices: list[DanfossDevice],
        *,
        rooms: list[RoomState] | None,
        local_attrs: dict[str, dict[str, Any]] | None,
        holidays: dict[str, Any] | None,
        device_home: dict[str, str] | None,
        relays: dict[str, list[dict[str, Any]]] | None,
        head_sensors: dict[str, str] | None,
        device_rooms: dict[str, str] | None,
        kept: frozenset[str],
    ) -> None:
        now = time.monotonic()
        self._kept = kept
        self._bare = {d.id: d for d in devices}
        self._read_at = {
            d.id: self._read_at.get(d.id, now) if d.id in kept else now for d in devices
        }
        for table in (self._heard_at, self._shown_online):
            for gone in table.keys() - self._bare.keys():
                table.pop(gone)
        for dev_id, overlay in self._cloud_overlay.items():
            if dev_id not in kept:
                overlay.expire_pushed(now=now, polled=self._bare.get(dev_id))
        if kept:
            if rooms is not None:
                known = {r.group_id for r in rooms}
                rooms = rooms + [
                    r
                    for r in self._last_rooms
                    if r.group_id not in known and any(m in kept for m in r.members)
                ]
            if relays is not None:
                relays = {**{k: v for k, v in self._relay_rooms.items() if k in kept}, **relays}
            if head_sensors is not None:
                head_sensors = {
                    **{k: v for k, v in self._head_sensors.items() if k in kept},
                    **head_sensors,
                }
            if device_rooms:
                device_rooms = {
                    **{k: v for k, v in self._head_rooms.items() if k in kept},
                    **device_rooms,
                }
        self._devices = {d.id: d for d in devices}
        if local_attrs is not None:
            self._local_attrs = dict(local_attrs)

        descriptors: list[dict[str, Any]] = []
        self._by_friendly.clear()
        self._by_node.clear()
        if rooms is not None:
            self._grouped = {m for r in rooms for m in r.members}
        if relays is not None:
            self._relay_rooms = {rid: list(r) for rid, r in relays.items()}
        if head_sensors is not None:
            self._head_sensors = dict(head_sensors)
        if device_rooms:
            self._head_rooms = dict(device_rooms)
        self._friendly_of = unique_friendly_names([d for d in devices if _is_published(d)])
        for dev in devices:
            if dev.node_id:
                self._by_node[dev.node_id] = dev
            if _is_published(dev):
                build_id = self.firmware.software_build_id(dev.id) if self.firmware else None
                desc = encode_z2m_descriptor(
                    replace(dev, software_build_id=build_id) if build_id else dev
                )
                desc["friendly_name"] = self._friendly_of[dev.id]
                if dev.is_head:
                    desc.setdefault("danfoss", {})["set_keys"] = self.set_keys_for(dev)
                    sensor_id = self._head_sensors.get(dev.id)
                    if sensor_id and dev.id not in self._grouped:
                        desc["danfoss"]["room_sensor"] = sensor_id
                    head_room = self._head_rooms.get(dev.id)
                    if head_room:
                        desc["danfoss"]["room_id"] = str(head_room)
                elif dev.is_relay:
                    desc.setdefault("danfoss", {})["set_keys"] = self.relay_set_keys_for(dev)
                elif dev.is_sensor:
                    desc.setdefault("danfoss", {})["set_keys"] = self.sensor_set_keys_for(dev)
                else:
                    desc.setdefault("danfoss", {})["set_keys"] = []
                if device_home and dev.id in device_home:
                    desc.setdefault("danfoss", {})["home_id"] = str(device_home[dev.id])
                self._by_friendly[desc["friendly_name"]] = dev
                descriptors.append(desc)

        self._transport.publish(
            f"{self._base}/bridge/devices",
            json.dumps(descriptors),
            retain=True,
        )

        if rooms is not None:
            self._last_rooms = rooms
            self._publish_rooms(always=True)
        else:
            self._publish_rooms(temperatures=True)

        if holidays is not None:
            self._transport.publish(
                f"{self._base}/bridge/holidays",
                json.dumps(holidays),
                retain=True,
            )

        if relays is not None:
            self.publish_relays(relays)

        for dev in devices:
            if _is_published(dev):
                self.publish_device(dev)

        self._publish_structure(devices)

    def _effective(self, dev: DanfossDevice, now: float) -> DanfossDevice:
        """``dev`` as published: the overlay laid on it, and offline once its values are too old."""
        overlay = self._cloud_overlay.get(dev.id)
        if overlay is not None:
            dev = overlay.apply_to(dev)
        if dev.online and self._is_stale(dev.id, now):
            dev = replace(dev, online=False)
        return dev

    def _is_stale(self, dev_id: str, now: float) -> bool:
        """True if the device was neither read nor heard for ``stale_after_s``."""
        if self.stale_after_s is None:
            return False
        at = max(self._read_at.get(dev_id, now), self._heard_at.get(dev_id, 0.0))
        return now - at > self.stale_after_s

    def refresh_freshness(self) -> None:
        """After a failed read: publish offline the devices whose last values are now too old, and
        the rooms if anything they show changed (their temperature included)."""
        with self._publish_lock:
            now = time.monotonic()
            for dev in list(self._bare.values()):
                shown = self._shown_online.get(dev.id)
                if shown is not None and shown != self._effective(dev, now).online:
                    self._publish_device(dev)
            self._publish_rooms(temperatures=True)

    def _room_now(self, room: RoomState, now: float) -> RoomState:
        """``room`` with its values taken from its heads as published, not from the list alone."""
        members = [self._effective(self._bare[m], now) for m in room.members if m in self._bare]
        if not members:
            return room
        fresh = aggregate_room(
            Room(room.group_id, room.name, room.pid, room.home_gid or "", room.members), members
        )
        return replace(
            fresh, home_gid=room.home_gid, sensor=room.sensor, head_count=room.head_count
        )

    def _publish_rooms(self, *, always: bool = False, temperatures: bool = False) -> None:
        """Publish ``bridge/rooms`` and ``bridge/rooms_by_id`` from the heads as last published.

        Without ``always``, only if a room's online flag, mode, setpoints, heating or preheating
        changed: a temperature alone waits for the next poll (which asks for ``temperatures`` even
        when it fails), or each report would resend every room.
        """
        if not always and not self._last_rooms:
            return  # never read: the topic may hold the rooms of an earlier run
        now = time.monotonic()
        rooms = [self._room_now(r, now) for r in self._last_rooms]
        shown = {
            r.group_id: (
                r.online,
                r.mode,
                r.setpoint,
                r.heating,
                r.preheating,
                dict(r.setpoints),
            )
            for r in rooms
        }
        if not (always or temperatures) and shown == self._room_shown:
            return
        rooms_payload = [
            {
                "group_id": r.group_id,
                "name": r.name,
                "pid": r.pid,
                "home_id": r.home_gid,
                "members": list(r.members),
                "head_count": r.head_count,
                "online": r.online,
                "temperature": r.temperature,
                "setpoint": r.setpoint,
                "setpoints": dict(r.setpoints),
                "mode": r.mode,
                "heating": r.heating,
                "preheating": r.preheating,
                "sensor": r.sensor,
            }
            for r in rooms
        ]
        payload = json.dumps(rooms_payload)
        if not always and payload == self._rooms_sent:
            return
        self._transport.publish(f"{self._base}/bridge/rooms", payload, retain=True)
        # Additive, beside the unchanged ``bridge/rooms`` array: the rooms by key, for the
        # descriptor's read pointers (a numeric index into the array would read another room).
        self._transport.publish(
            f"{self._base}/{ROOMS_BY_ID_TOPIC}", json.dumps(rooms_by_id(rooms)), retain=True
        )
        self._room_shown = shown
        self._rooms_sent = payload

    def publish_cloud_health(self, payload: dict[str, Any]) -> None:
        """Publish ``bridge/cloud`` (retained): how the reads of the cloud are going."""
        self._transport.publish(f"{self._base}/{CLOUD_TOPIC}", json.dumps(payload), retain=True)

    def apply_read_back(
        self,
        dev_id: str,
        dps: dict[str, Any],
        target: float,
        *,
        asked_at: float,
        setting: str = "comfort",
        earlier: Iterable[float] = (),
    ) -> bool:
        """Lay on a head what the per-device route returned after a setpoint command.

        To call only once ``dps`` shows the command. True if the ACTIVE setpoint is ``target`` too;
        while it is not, only the per-mode settings are taken: the route may still return the
        active setpoint of before, that a push may already have replaced. ``asked_at`` is when the
        read was sent (monotonic): a setpoint the head reported since is newer, and stays.
        ``setting`` is the per-mode setting written, ``earlier`` the targets of the commands before.
        """
        with self._publish_lock:
            bare = self._bare.get(dev_id)
            if bare is None:
                return True  # gone since: nothing left to follow
            read = apply_dps_overlay(bare, dps)
            fields: dict[str, Any] = {f"setpoints:{setting}": target}
            reached = dps.get("171") is not None and read.setpoint == target
            overlay = self._cloud_overlay.setdefault(dev_id, HeadOverlay())
            if reached and not overlay.heard_since("setpoint", asked_at):
                fields["setpoint"] = target
            overlay.merge_read_back(fields, polled=bare, now=time.monotonic(), earlier=earlier)
            self._publish_device(bare)
            self._publish_rooms()
            return reached

    def _publish_structure(self, devices: list[DanfossDevice]) -> None:
        """Publish ``bridge/info`` and ``bridge/descriptor`` (both retained), only when the
        structure changed. The descriptor is built from the last known rooms, so a failed group read
        this cycle does not flip every head to "isolated" in the retained document. On a build
        failure the descriptor topic is cleared once (empty retained payload, per the format)."""
        info = build_info(devices, self._last_rooms)
        if info != self._last_info:
            self._last_info = info
            self._transport.publish(f"{self._base}/{INFO_TOPIC}", json.dumps(info), retain=True)
        try:
            doc = build_descriptor(
                devices,
                self._last_rooms,
                base_topic=self._base,
                friendly_of=self._friendly_of,
                gate=self.head_settings_gate,
                cadence_s=self.poll_interval,
            )
        except Exception:  # noqa: BLE001 - a descriptor hiccup must never break the poll loop
            _LOGGER.exception("danfoss2mqtt: could not build the regulation descriptor")
            if not self._descriptor_cleared:
                self._transport.publish(f"{self._base}/{DESCRIPTOR_TOPIC}", "", retain=True)
                self._last_descriptor = None
                self._descriptor_cleared = True
            return
        self._descriptor_cleared = False
        if doc != self._last_descriptor:
            self._last_descriptor = doc
            self._transport.publish(
                f"{self._base}/{DESCRIPTOR_TOPIC}", json.dumps(doc), retain=True
            )

    def publish_device(self, dev: DanfossDevice) -> None:
        """Publish availability and state for a single ``DanfossDevice``.

        The cloud-MQTT overlay (``apply_cloud_push``) is layered here, over the polled baseline:
        its device fields win over the poll (for a limited time only for those the device list also
        returns, ``HeadOverlay.expire_pushed``), and its decoded attrs are merged with the
        local-tunnel attrs (tunnel wins on a key present in both — the on-demand reader is
        authoritative). Nothing is layered for a head with no push yet.
        """
        with self._publish_lock:
            self._publish_device(dev)

    def _publish_device(self, dev: DanfossDevice) -> None:
        self._bare[dev.id] = dev
        overlay = self._cloud_overlay.get(dev.id)
        dev = self._effective(dev, time.monotonic())
        self._shown_online[dev.id] = dev.online
        friendly = self._friendly_for(dev)
        self._by_friendly[friendly] = dev
        if dev.node_id:
            self._by_node[dev.node_id] = dev
        self._transport.publish(
            f"{self._base}/{friendly}/availability",
            AVAIL_ONLINE if dev.online else AVAIL_OFFLINE,
            retain=True,
        )
        local_attrs = self._merged_local_attrs(dev.id, overlay)
        state = encode_z2m_state(dev, local_attrs=local_attrs)
        if dev.is_relay and not state:
            return
        self._transport.publish(
            f"{self._base}/{friendly}",
            json.dumps(state),
            retain=True,
        )

    def _friendly_for(self, dev: DanfossDevice) -> str:
        """Topic segment of ``dev``: the unique name fixed by the last ``publish_fleet``.

        A device published on its own before any fleet publish gets its plain name, unless another
        device already holds it: two devices must never share a topic (one would overwrite the
        other's state, and a ``/set`` would be routed to the wrong one).
        """
        known = self._friendly_of.get(dev.id)
        if known is not None:
            return known
        name = clean_friendly_name(dev.name, dev.id)
        holder = self._by_friendly.get(name)
        if holder is not None and holder.id != dev.id:
            name = _disambiguated(name, dev, set(self._by_friendly))
        self._friendly_of[dev.id] = name
        return name

    def _merged_local_attrs(
        self, dev_id: str, overlay: HeadOverlay | None
    ) -> dict[str, Any] | None:
        """Local-tunnel attrs for ``dev_id`` with the cloud overlay's attrs underneath them.

        The local tunnel is the on-demand reader (fresher by request), so a key it supplies wins
        over the same key from the opportunistic cloud push. Returns ``None`` when neither source
        has anything, so ``encode_z2m_state`` adds no tunnel-grade fields.
        """
        tunnel_attrs = self._local_attrs.get(dev_id)
        if overlay is None or not overlay.local_attrs:
            return tunnel_attrs
        return {**overlay.local_attrs, **(tunnel_attrs or {})}

    def apply_cloud_push(self, cid: str, dps: dict[str, Any]) -> DanfossDevice | None:
        """Overlay one cloud-MQTT report of head ``cid`` onto its read state, and republish it.

        ``cid`` is the head's Zigbee node id (``DanfossDevice.node_id``); ``dps`` the report's DP
        map. Two things are read from it: the raw Zigbee frame (DP ``"199"``, ``decode_dp199``) and
        the DPs the gateway already decoded, which the device list returns minutes late: mode,
        setpoint, heating and temperature of a head (2, 3, 162, 169, 170, 171:
        ``decode_pushed_dps``), readings of a room sensor (1, 2, 4: ``decode_pushed_sensor_dps``).
        A no-op (returns ``None``) when the report carries neither, or for an unknown device. On
        success the device is republished in the Z2M dialect and returned updated. The
        HTTP-poll and local-tunnel paths are untouched: this only fills the overlay when a push
        arrives.
        """
        if not cid or not isinstance(dps, dict):
            return None
        raw = dps.get("199")
        decoded = decode_dp199(raw) if raw is not None else None
        pushed = decode_pushed_dps(dps)
        with self._publish_lock:
            dev = self._by_node.get(cid)
            if dev is None:
                _LOGGER.debug("danfoss2mqtt: push for unknown head %s - ignored", cid)
                return None
            if dev.product_id in ICON_PRODUCTS:
                return None  # a push is decoded as a head's or a sensor's
            if not dev.is_head:
                pushed = decode_pushed_sensor_dps(dps) if dev.is_sensor else {}
            overlay = self._cloud_overlay.setdefault(dev.id, HeadOverlay())
            at = time.monotonic()
            surfaced = decoded is not None and overlay.merge(decoded, now=time.time(), at=at)
            surfaced = overlay.merge_pushed(pushed, now=at) or surfaced
            if not surfaced:
                return None
            self._heard_at[dev.id] = at
            self.last_push_at = time.time()
            bare = self._bare.get(dev.id, dev)
            self._publish_device(bare)
            self._publish_rooms()
            return overlay.apply_to(bare)

    def on_cloud_frame(self, gateway_id: str, frame: Any) -> None:
        """Route a decoded cloud-MQTT inbound frame to the overlay (``apply_cloud_push``).

        Matches the ``mqtt_client.CloudMqttLink.on_frame`` signature, so a live listen-only link
        feeds the overlay with no glue at the call site: ``link.on_frame = daemon.on_cloud_frame``.
        Runs on the MQTT client's network thread; it only touches the daemon's own state and
        republishes through the transport. ``gateway_id`` is unused here: ``apply_cloud_push``
        routes by the head's ``cid`` (its Zigbee node id), which the frame's ``data`` carries. A
        frame with no ``cid``/``dps`` (e.g. a poll-control check-in, or a publish echo) is ignored.
        """
        data = getattr(frame, "data", None)
        if not isinstance(data, dict):
            return
        cid = data.get("cid")
        dps = data.get("dps")
        if not isinstance(cid, str) or not isinstance(dps, dict):
            return
        self.apply_cloud_push(cid, dps)

    def _handle_set(self, topic: str, raw_payload: str) -> None:
        if self._on_device_set is None:
            return
        prefix = f"{self._base}/"
        if not topic.startswith(prefix) or not topic.endswith("/set"):
            return
        friendly = topic[len(prefix) : -len("/set")]
        dev = self._by_friendly.get(friendly)
        if dev is None:
            _LOGGER.warning("danfoss2mqtt daemon: unknown target %s", friendly)
            return
        try:
            payload = json.loads(raw_payload)
            if not isinstance(payload, dict):
                raise ValueError("JSON object expected")
        except ValueError as err:
            _LOGGER.warning("danfoss2mqtt daemon: invalid JSON on %s: %s", topic, err)
            return
        self._on_device_set(dev, payload)

    def publish_bridge_response(
        self, action: str, reply: dict[str, Any], *, transaction: Any = None
    ) -> None:
        """Publish an RPC reply on ``<base>/bridge/response/<action>``."""
        out = dict(reply)
        if transaction is not None and "transaction" not in out:
            out["transaction"] = transaction
        self._transport.publish(
            f"{self._base}/bridge/response/{action}", json.dumps(out), retain=False
        )

    def _handle_bridge_request(self, topic: str, raw_payload: str) -> None:
        prefix = f"{self._base}/bridge/request/"
        if not topic.startswith(prefix):
            return
        action = topic[len(prefix) :]
        try:
            payload = json.loads(raw_payload) if raw_payload else {}
            if not isinstance(payload, dict):
                raise ValueError("JSON object expected")
        except ValueError as err:
            self.publish_bridge_response(
                action, {"status": "error", "error": f"invalid JSON: {err}"}
            )
            return

        tx = payload.get("transaction")
        if self._on_bridge_request is None:
            reply: dict[str, Any] = {"status": "error", "error": "unsupported request"}
        else:
            try:
                data = self._on_bridge_request(action, payload)
                if data is None:
                    # Deferred/async handler will publish its own response via
                    # ``publish_bridge_response`` once the underlying call completes.
                    return
                reply = {"status": "ok", "data": data}
            except Exception as err:  # noqa: BLE001
                reply = {"status": "error", "error": str(err)}
        self.publish_bridge_response(action, reply, transaction=tx)


# Zigbee2MQTT ``/set`` fields the standalone cloud bridge has NO proven path 1a for from the
# CloudClient alone (``docs/interface-contract.md``, real-hardware W-3 2026-11-19):
#   - child lock (DP 30) applies only over Tuya cloud MQTT, not HTTP ``settings.change``;
#   - window detection (DP 116) is a local-tunnel-only write;
#   - preheat / programming mode (Zigbee attr 0x0025), external room sensor, load balancing and the
#     weekly schedule reach the head only through the local tunnel.
# Accepting them on ``/set`` and dropping them silently is a lie; we log instead.
_CLOUD_UNSUPPORTED_SET_KEYS = frozenset(
    {
        "keypad_lockout",
        "child_lock",
        "window_open_feature",
        "viewing_direction",
        "max_heat_setpoint_limit",
        "min_heat_setpoint_limit",
        "programming_operation_mode",
        "external_measured_room_sensor",
        "window_open_external",
        "load_room_mean",
        "weekly_schedule",
    }
)

# Fields the bridge answers to but that carry no write (state echoes / mode label).
_CLOUD_IGNORED_SET_KEYS = frozenset({"system_mode"})


def _group_setpoint_dps(setpoint_c: float, mode: str | None) -> dict[str, int]:
    """Build the mode-aware group DPs for a ``/set`` ``occupied_heating_setpoint`` (°C).

    In the Zigbee2MQTT dialect ``occupied_heating_setpoint`` is the head's ACTIVE setpoint, so the
    write must target the setting of its CURRENT mode/slot, never comfort unconditionally: comfort
    (DP 118) in ``at_home``, setback (DP 109 + 119) in ``leaving_home``. Mirrors the room climate's
    ``DanfossClimate.async_set_temperature`` in ha-danfoss-ally ("per current mode"). Raises
    ``CloudWriteError`` for any other mode, which has no proven path-1a group method, so the caller
    refuses rather than silently moving the comfort setpoint (real hardware, 2026-11-22: writing it
    on a head in a setback slot changed comfort while the active setpoint stayed put).
    """
    dps_nums = MODE_GROUP_SETPOINT_DP.get(mode or "")
    if not dps_nums:
        raise CloudWriteError(
            "setpoint editable only in comfort (at_home) or setback (leaving_home) mode; "
            f"current mode: {mode!r}"
        )
    encoded = encode_setpoint(setpoint_c, SETPOINT_MIN, SETPOINT_MAX, SETPOINT_STEP)
    return {str(dp): encoded for dp in dps_nums}


def _is_published(dev: DanfossDevice) -> bool:
    return dev.is_head or dev.is_sensor or dev.is_relay or dev.is_floor_heating


async def _build_rooms(
    client: CloudClient, devices: list[DanfossDevice], *, quiet: bool = False
) -> list[RoomState] | None:
    """Aggregate the account's rooms (Tuya groups) from the freshly polled ``devices``.

    Returns ``None`` (leave ``bridge/rooms`` untouched this cycle) if the room read fails, so a
    transient rooms hiccup never loses the device publish. Heads absent from this poll are simply
    not aggregated; an empty account still yields ``[]`` so the topic is published. ``quiet``: the
    last read failed too, and was already said.
    """
    try:
        groups = await client.async_list_room_groups()
    except CloudError as err:
        level = logging.DEBUG if quiet else logging.WARNING
        _LOGGER.log(level, "danfoss2mqtt: could not read rooms this cycle: %s", err)
        return None
    by_id = {d.id: d for d in devices}
    out = []
    for room in groups:
        members = [by_id[m] for m in room.members if m in by_id]
        # Icon rooms are read only: published as a room, they would get a thermostat and a schedule.
        if room.pid in ICON_PRODUCTS or any(d.is_floor_heating for d in members):
            continue
        out.append(aggregate_room(room, members))
    return out


async def _build_holidays(client: CloudClient, *, quiet: bool = False) -> dict[str, Any] | None:
    """Per-home holiday state keyed by home gid (``bridge/holidays`` contract §3), or ``None``.

    The Companion ingests ``bridge/holidays`` as a dict ``{gid: {...}}``; ``async_list_holidays``
    returns a per-home list, remapped here. ``None`` on failure leaves the topic untouched.
    """
    try:
        items = await client.async_list_holidays()
    except CloudError as err:
        level = logging.DEBUG if quiet else logging.WARNING
        _LOGGER.log(level, "danfoss2mqtt: could not read holidays this cycle: %s", err)
        return None
    return {str(h["gid"]): h for h in items if h.get("gid") is not None}


def _disambiguated(name: str, dev: DanfossDevice, taken: set[str]) -> str:
    """A name for ``dev`` not in ``taken``: ``"<name> (<category>)"``, then with the id's tail."""
    candidate = f"{name} ({dev.category})"
    if candidate in taken:
        candidate = f"{candidate} {dev.id[-4:]}"
    if candidate in taken:
        candidate = f"{name} ({dev.id})"
    return candidate


def unique_friendly_names(devices: list[DanfossDevice]) -> dict[str, str]:
    """``dev.id -> friendly_name``, unique across the fleet (the name is the MQTT topic segment).

    In the Danfoss app a room sensor is usually named after its room, and so is the single head of
    a one-head room: both then had the same topic, each overwriting the other's retained state, and
    a ``/set`` was routed to whichever was published last. A name used once is kept as is. When
    several devices share a name, the head keeps it (its topic is the one that takes writes, and
    stays stable) and the others get ``"<name> (<category>)"``; devices still colliding (same
    category) get the tail of their id. The order is deterministic (heads first, then by id), so a
    name does not move between two polls.
    """
    by_name: dict[str, list[DanfossDevice]] = {}
    for dev in devices:
        by_name.setdefault(clean_friendly_name(dev.name, dev.id), []).append(dev)
    out: dict[str, str] = {}
    taken: set[str] = {name for name, devs in by_name.items() if len(devs) == 1}
    for name, devs in by_name.items():
        if len(devs) == 1:
            out[devs[0].id] = name
    for name in sorted(n for n, devs in by_name.items() if len(devs) > 1):
        for i, dev in enumerate(sorted(by_name[name], key=lambda d: (not d.is_head, d.id))):
            chosen = name if i == 0 and dev.is_head else _disambiguated(name, dev, taken)
            if chosen in taken:
                chosen = _disambiguated(name, dev, taken)
            out[dev.id] = chosen
            taken.add(chosen)
    return out


# How long the gateway's echo of a cloud-MQTT setting write is awaited before the per-device read.
SETTING_CONFIRM_TIMEOUT_S = 15.0


async def _mqtt_write_confirmed(
    link: CloudMqttLink, client: CloudClient, dev: DanfossDevice, dps: dict[int, bool | int]
) -> str:
    """Publish ``dps`` to an isolated head over cloud MQTT and confirm it, never optimistically.

    Confirmed by the gateway's echo (inbound report of each DP for that node), else by one read of
    the head through the per-device cloud route. Returns how it was confirmed ("echo" / "cloud");
    raises ``CloudWriteError`` when nothing confirms it.
    """
    node, gateway = dev.node_id or "", dev.mesh_id or ""
    waiters = [
        asyncio.ensure_future(
            link.await_confirmation(node, dp, value, timeout_s=SETTING_CONFIRM_TIMEOUT_S)
        )
        for dp, value in dps.items()
    ]
    await asyncio.sleep(0)  # listen before publishing: a fast gateway must not answer unheard
    try:
        await link.publish_dp(gateway, node, {str(dp): v for dp, v in dps.items()})
        echoed = all(await asyncio.gather(*waiters))
    except Exception as err:  # noqa: BLE001 - any send failure is a refused write, never blind
        for waiter in waiters:
            waiter.cancel()
        raise CloudWriteError(f"cloud-MQTT publish failed: {type(err).__name__}") from err
    if echoed:
        return "echo"
    fresh = await client.async_get_device_dps(dev.id)
    if fresh and all(fresh.get(str(dp)) == value for dp, value in dps.items()):
        return "cloud"
    raise CloudWriteError("not confirmed: no echo from the gateway and the cloud still differs")


async def write_head_settings(
    client: CloudClient,
    daemon: StandaloneDanfoss2MqttDaemon,
    dev: DanfossDevice,
    payload: dict[str, Any],
) -> tuple[set[str], bool]:
    """Write the setting keys of a ``/set`` payload on their proven channel (``head_settings``).

    Returns (keys handled here, whether a write was sent). A key the head does not accept right now
    (gate closed, no channel) is not handled: the caller logs it as unsupported. A refused value or
    an unconfirmed write is logged and nothing is retried.
    """
    asked = {k for k in payload if k in SETTING_KEYS}
    allowed = daemon.allowed_setting_keys(dev)
    keys = asked & allowed
    if not keys:
        return set(), False
    try:
        dps = setting_dps({k: payload[k] for k in keys}, dev)
    except CloudWriteError as err:
        _LOGGER.warning("danfoss2mqtt: head setting refused for %s: %s", dev.id, err)
        return keys, False
    try:
        if daemon.is_grouped(dev):
            resolved = await client.async_resolve_group(dev.id)
            if resolved is None:
                raise CloudWriteError("head no longer in a room")
            group_id, _pid = resolved
            await client.async_group_publish(group_id, {str(dp): v for dp, v in dps.items()})
            _LOGGER.info(
                "danfoss2mqtt: setting DP(s) %s published on room %s (every head of the room; "
                "applied by the heads within minutes), asked on head %s",
                sorted(dps),
                group_id,
                dev.id,
            )
        else:
            link = daemon.write_link
            if link is None:
                raise CloudWriteError("no publishing cloud-MQTT link")
            how = await _mqtt_write_confirmed(link, client, dev, dps)
            _LOGGER.info(
                "danfoss2mqtt: setting DP(s) %s written on head %s over cloud MQTT (confirmed: %s)",
                sorted(dps),
                dev.id,
                how,
            )
    except CloudError as err:
        _LOGGER.warning("danfoss2mqtt: head setting write failed for %s: %s", dev.id, err)
        return keys, False
    return keys, True


# The relay -> room linkage is account configuration, changed by hand in the app and rarely: it is
# re-read at most this often (one request per relay), not on every poll cycle.
RELAY_LINKS_TTL_SECONDS = 3600.0


class RelayLinks:
    """Boiler relays' room linkage for ``bridge/relays``, read sparingly from the cloud.

    One ``async_relay_rooms`` request per relay, at most every ``RELAY_LINKS_TTL_SECONDS`` (or at
    once when a relay appears). A relay whose read fails keeps its previous rooms and is retried on
    the next cycle; a relay gone from the fleet is dropped. ``refresh`` re-reads one relay at once
    (around a ``room_link`` write), outside the TTL.
    """

    def __init__(self, ttl: float = RELAY_LINKS_TTL_SECONDS) -> None:
        self._ttl = ttl
        self._rooms: dict[str, list[dict[str, Any]]] = {}
        self._read_at: dict[str, float] = {}

    async def refresh(self, client: CloudClient, relay_id: str) -> list[dict[str, Any]]:
        """Read one relay's rooms now and keep them. Raises ``CloudError`` on a failed read (the
        previous rooms stand)."""
        rooms = await client.async_relay_rooms(relay_id)
        clean = [
            {
                "room_id": str(r.get("room_id")),
                "name": r.get("name"),
                "linked": bool(r.get("linked")),
            }
            for r in rooms
            if isinstance(r, dict) and r.get("room_id") is not None
        ]
        self._rooms[relay_id] = clean
        self._read_at[relay_id] = time.monotonic()
        return list(clean)

    def snapshot(self) -> dict[str, list[dict[str, Any]]]:
        """The linkage known now, keyed by relay id (what ``bridge/relays`` carries)."""
        return {rid: list(rooms) for rid, rooms in self._rooms.items()}

    async def read(
        self, client: CloudClient, devices: list[DanfossDevice]
    ) -> dict[str, list[dict[str, Any]]] | None:
        """Current linkage keyed by relay id, or ``None`` when nothing is known yet.

        ``None`` leaves ``bridge/relays`` untouched (no relay read succeeded so far); a fleet
        without any relay yields ``{}`` so the topic is published empty.
        """
        relay_ids = [d.id for d in devices if d.is_relay]
        for gone in set(self._rooms) - set(relay_ids):
            self._rooms.pop(gone, None)
            self._read_at.pop(gone, None)
        now = time.monotonic()
        for relay_id in relay_ids:
            last = self._read_at.get(relay_id)
            if last is not None and now - last < self._ttl:
                continue
            try:
                await self.refresh(client, relay_id)
            except CloudError:
                _LOGGER.warning("danfoss2mqtt: could not read a relay's rooms this cycle")
                continue
        if relay_ids and not self._rooms:
            return None
        return self.snapshot()


# Read-back of a ``room_link`` write: the relay's rooms are re-read up to this many times, this
# far apart, until the room shows the asked state.
RELAY_CONFIRM_ATTEMPTS = 3
RELAY_CONFIRM_DELAY_S = 5.0


async def write_relay_link(
    client: CloudClient,
    daemon: StandaloneDanfoss2MqttDaemon,
    links: RelayLinks,
    dev: DanfossDevice,
    raw: Any,
) -> bool:
    """Link / unlink one room to boiler relay ``dev`` (``room_link`` on its ``/set``).

    Validated against a FRESH read of the relay's rooms (the room must be one it lists; its last
    linked room is never unlinked), written with ``async_relay_bind`` (one room), then confirmed by
    re-reading the relay's rooms. Never optimistic: ``bridge/relays`` only ever carries what the
    cloud read back. Returns True when the relay's rooms were read (the caller republishes
    ``bridge/relays`` at once), False when nothing was read (refused before any request).
    """
    if not dev.is_relay:
        _LOGGER.warning("danfoss2mqtt: room_link refused for %s: not a boiler relay", dev.id)
        return False
    if not daemon.relay_links_gate.open_for(dev.id):
        _LOGGER.warning(
            "danfoss2mqtt: room_link refused for relay %s: relay linkage writes are closed "
            "(add-on option relay_links_writes / relay_links_trial_relay)",
            dev.id,
        )
        return False
    try:
        request = parse_room_link(raw)
    except CloudWriteError as err:
        _LOGGER.warning("danfoss2mqtt: room_link refused for relay %s: %s", dev.id, err)
        return False
    try:
        rooms = await links.refresh(client, dev.id)
    except CloudError as err:
        _LOGGER.warning(
            "danfoss2mqtt: room_link not sent for relay %s: its rooms could not be read: %s",
            dev.id,
            err,
        )
        return False
    try:
        needed = check_room_link(request, rooms)
    except CloudWriteError as err:
        _LOGGER.warning(
            "danfoss2mqtt: room_link refused for relay %s, room %s: %s",
            dev.id,
            request.room_id,
            err,
        )
        return True
    if not needed:
        _LOGGER.info(
            "danfoss2mqtt: room %s already %s relay %s; nothing sent",
            request.room_id,
            "linked to" if request.linked else "unlinked from",
            dev.id,
        )
        return True
    try:
        await client.async_relay_bind(dev.id, request.room_id, request.linked)
    except CloudError as err:
        _LOGGER.warning(
            "danfoss2mqtt: room_link write failed for relay %s, room %s: %s",
            dev.id,
            request.room_id,
            err,
        )
    for attempt in range(RELAY_CONFIRM_ATTEMPTS):
        if attempt:
            await asyncio.sleep(RELAY_CONFIRM_DELAY_S)
        try:
            rooms = await links.refresh(client, dev.id)
        except CloudError:
            continue
        if link_confirmed(request, rooms):
            _LOGGER.info(
                "danfoss2mqtt: room %s %s relay %s (confirmed by a read of the relay's rooms)",
                request.room_id,
                "linked to" if request.linked else "unlinked from",
                dev.id,
            )
            return True
    _LOGGER.warning(
        "danfoss2mqtt: room_link on relay %s, room %s NOT confirmed: the relay's rooms still "
        "show the previous state (published as read)",
        dev.id,
        request.room_id,
    )
    return True


# Which Tuya room each device sits in is account configuration too (rooms are rearranged by hand in
# the app, rarely): one ``sort.list`` request per home, at most this often.
DEVICE_ROOMS_TTL_SECONDS = 3600.0


class DeviceRooms:
    """Device -> Tuya room map (``async_device_rooms``), read sparingly, to place room sensors.

    One request per home, at most every ``DEVICE_ROOMS_TTL_SECONDS`` (or at once when a home
    appears); the homes are those of the last device list (``client.device_list_homes``), so no
    extra home read. A home whose read fails keeps its previous map and is retried on the next
    cycle; a home gone from the account is dropped. Read only.
    """

    def __init__(self, ttl: float = DEVICE_ROOMS_TTL_SECONDS) -> None:
        self._ttl = ttl
        self._maps: dict[str, dict[str, str]] = {}
        self._read_at: dict[str, float] = {}
        self._conflicts = 0

    async def read(
        self, client: CloudClient, keep: frozenset[str] | set[str] = frozenset()
    ) -> dict[str, str]:
        """Merged {devId: room_id} of every home known so far ({} when nothing is known).

        ``keep`` names homes absent from the last list that still count (``FleetMemory``).
        """
        raw = getattr(client, "device_list_homes", None)
        homes = list(raw) if isinstance(raw, dict) else []
        for gone in set(self._maps) - set(homes) - keep:
            self._maps.pop(gone, None)
            self._read_at.pop(gone, None)
        now = time.monotonic()
        for gid in homes:
            last = self._read_at.get(gid)
            if last is not None and now - last < self._ttl:
                continue
            try:
                self._maps[gid] = await client.async_device_rooms(gid)
            except CloudError:
                _LOGGER.warning("danfoss2mqtt: could not read a home's device rooms this cycle")
                continue
            self._read_at[gid] = now
        return self.merged()

    def merged(self) -> dict[str, str]:
        """{devId: room_id} of every home known so far."""
        merged: dict[str, str] = {}
        for device_map in self._maps.values():
            merged.update(device_map)
        return merged

    def store(self, gid: str, device_map: dict[str, str]) -> None:
        """Keep a home's map read elsewhere (a ``sensor_room`` read-back) as its fresh read."""
        self._maps[gid] = dict(device_map)
        self._read_at[gid] = time.monotonic()

    def attach(
        self, rooms: list[RoomState], devices: list[DanfossDevice], device_rooms: dict[str, str]
    ) -> list[RoomState]:
        """``attach_room_sensors``, logging (once per change, no id) groups whose heads disagree."""
        out, conflicts = attach_room_sensors(rooms, devices, device_rooms)
        if conflicts != self._conflicts:
            self._conflicts = conflicts
            if conflicts:
                _LOGGER.warning(
                    "danfoss2mqtt: %d room group(s) have heads in different Tuya rooms; "
                    "no room sensor is attached to them",
                    conflicts,
                )
        return out


async def build_cloud_mqtt_listener(
    config: BridgeConfig,
    client: CloudClient,
    daemon: StandaloneDanfoss2MqttDaemon,
    *,
    listen_only: bool = True,
) -> CloudMqttLink | None:
    """Build a LISTEN-ONLY cloud-MQTT link whose decoded frames feed the DP 199 overlay.

    The link's ``on_frame`` is ``daemon.on_cloud_frame``, so every authenticated inbound frame is
    routed to ``apply_cloud_push`` (DP 199 -> read-state overlay). It is always ``listen_only`` —
    the bridge only consumes pushes on this channel, it never publishes over it.

    Credentials are derived from the bridge client's OWN session (``mqtt_identity`` / ``session``),
    logging in once if that session is not yet complete, and from the config's region/sign/ch/device
    material; a ``creds_provider`` rebuilds them from the current session on each reconnect, so a
    rotated session is picked up. Gateway crypto comes from ``async_fetch_gateway_keys``.

    Returns ``None`` (logged, never raised) when the material is incomplete — an incomplete session,
    no gateway with a local key, or missing sign/ch/device config. Does NOT open the connection
    (``link.start``); the caller starts it off the event loop.
    """
    if not (config.sign_key and config.ch_key and config.device_id):
        _LOGGER.warning("cloud-mqtt listener: sign_key/ch_key/device_id missing; skipped")
        return None

    def _complete(ident: dict[str, str | None], sess: dict[str, str | None]) -> bool:
        return bool(
            ident.get("uid")
            and ident.get("partner_identity")
            and sess.get("sid")
            and sess.get("ecode")
        )

    ident = client.mqtt_identity
    sess = client.session
    # One successful login at most: a session it left without uid/partnerIdentity would come back
    # the same, and each login sends the account's owner a notice.
    if not _complete(ident, sess) and not daemon.listener_logged_in:
        try:
            await client.async_login()
            daemon.listener_logged_in = True
        except CloudError as err:
            if isinstance(err, CloudAuthError):
                daemon.listener_logged_in = True  # refused: not asked again and again
            _LOGGER.warning("cloud-mqtt listener: login failed; skipped (%s)", err)
            return None
        ident = client.mqtt_identity
        sess = client.session
    if not _complete(ident, sess):
        _LOGGER.warning("cloud-mqtt listener: session incomplete (uid/partnerIdentity); skipped")
        return None

    try:
        gateways = await async_fetch_gateway_keys(client)
    except CloudError:
        _LOGGER.warning("cloud-mqtt listener: gateway key fetch failed; skipped", exc_info=True)
        return None
    if not gateways:
        _LOGGER.warning("cloud-mqtt listener: no gateway with a local key; skipped")
        return None

    def _fresh_creds() -> MqttCredentials:
        i = client.mqtt_identity
        s = client.session
        return build_credentials(
            region=config.region,
            sign_key=config.sign_key or "",
            sid=s.get("sid") or "",
            ecode=s.get("ecode") or "",
            uid=i.get("uid") or "",
            partner_identity=i.get("partner_identity") or "",
            device_id=config.device_id or "",
            ch_key=config.ch_key or "",
        )

    refs = {gw_id: GatewayRef(dev_id=gw_id, local_key=k.local_key) for gw_id, k in gateways.items()}
    return CloudMqttLink(
        credentials=_fresh_creds(),
        gateways=refs,
        creds_provider=_fresh_creds,
        on_frame=daemon.on_cloud_frame,
        listen_only=listen_only,
    )


# Reads of the per-device route after a setpoint command (seconds after the write), until it shows
# the command: the device list keeps the previous setpoint for minutes. The active setpoint follows
# the comfort setting by 1 to 2 minutes on real heads.
READ_BACK_DELAYS_S = (10.0, 60.0, 120.0, 180.0)


async def read_back_setpoint(
    client: CloudClient,
    daemon: StandaloneDanfoss2MqttDaemon,
    head_ids: list[str],
    dps: dict[str, int],
    earlier: tuple[float, ...] = (),
    delays: tuple[float, ...] = READ_BACK_DELAYS_S,
) -> None:
    """Follow a setpoint command on the per-device route and publish what the cloud read back.

    One request per head and per delay, stopping for a head as soon as it shows the command. Only
    what was read is published, never the asked value; a head that never shows it keeps the values
    of the device list and of its own reports.
    """
    # The per-mode setting is the proof (DP 118 or 119); DP 16 and 109 only repeat it.
    expected = {k: v for k, v in dps.items() if k in ("118", "119")}
    if not expected:
        return
    setting = "comfort" if "118" in expected else "setback"
    target = next(iter(expected.values())) / 10  # as written: tenths of °C
    waiting = list(head_ids)
    elapsed = 0.0
    for delay in delays:
        await asyncio.sleep(max(0.0, delay - elapsed))
        elapsed = delay
        for head_id in list(waiting):
            asked_at = time.monotonic()
            try:
                read = await client.async_get_device_dps(head_id)
            except Exception as err:  # noqa: BLE001 - a network error must not end the follow-up
                _LOGGER.debug("danfoss2mqtt: setpoint read-back failed: %s", type(err).__name__)
                continue
            if not read or any(read.get(k) != v for k, v in expected.items()):
                continue
            if daemon.apply_read_back(
                head_id, read, target, asked_at=asked_at, setting=setting, earlier=earlier
            ):
                waiting.remove(head_id)
        if not waiting:
            return


# The cloud-MQTT link is looked at this often; a new one is built after a delay that doubles.
LINK_CHECK_S = 30.0
LINK_RETRY_S = 60.0
LINK_RETRY_MAX_S = 1800.0
# Credentials the broker refused: this is the user's real account, so far less often.
LINK_REFUSED_RETRY_S = 900.0
LINK_REFUSED_RETRY_MAX_S = 3600.0
# A gateway the working link does not know: it may never have a local key.
LINK_GATEWAY_RETRY_MAX_S = 21600.0


NO_LINK, REFUSED, NEW_GATEWAY = "no link", "refused", "new gateway"
_LINK_RETRY = {
    NO_LINK: (LINK_RETRY_S, LINK_RETRY_MAX_S),
    REFUSED: (LINK_REFUSED_RETRY_S, LINK_REFUSED_RETRY_MAX_S),
    NEW_GATEWAY: (LINK_RETRY_S, LINK_GATEWAY_RETRY_MAX_S),
}


class CloudLinkKeeper:
    """Keep the cloud-MQTT link alive: paho reconnects by itself, this covers what it cannot.

    A link is built again when the first attempt failed (cloud or network down at start), when it
    stopped for good on refused credentials, or when a head's gateway is unknown to it (a gateway
    added since). ``build`` returns a link not started yet, or None.
    """

    def __init__(
        self,
        build: Callable[[], Awaitable[CloudMqttLink | None]],
        attach: Callable[[CloudMqttLink | None], None],
        gateways: Callable[[], set[str]],
    ) -> None:
        self._build = build
        self._attach = attach
        self._gateways = gateways
        self.link: CloudMqttLink | None = None
        # Per reason: the current delay and the time of the next try.
        self._backoff: dict[str, tuple[float, float]] = {}
        self._refused: CloudMqttLink | None = None  # the refused link already waited for

    @property
    def state(self) -> str:
        return self.link.state if self.link is not None else "waiting"

    def _reason(self) -> str | None:
        if self.link is None:
            return NO_LINK
        if self.link.state == STATE_REFUSED:
            return REFUSED
        if self._gateways() - set(self.link.gateways):
            return NEW_GATEWAY
        return None

    def _postpone(self, reason: str, now: float) -> float:
        first, most = _LINK_RETRY[reason]
        delay = min(most, max(first, self._backoff.get(reason, (0.0, 0.0))[0] * 2))
        self._backoff[reason] = (delay, now + delay)
        return delay

    async def check(self, now: float) -> None:
        """Build a new link if one is needed and it is time to."""
        reason = self._reason()
        if self.link is not None and self.link.connected:
            self._backoff = {r: b for r, b in self._backoff.items() if r == reason}
        if reason is None:
            return
        if reason == REFUSED and self._refused is not self.link:
            self._refused = self.link  # just stopped: wait before the next series of attempts
            delay = self._postpone(reason, now)
            _LOGGER.warning("danfoss2mqtt: cloud-MQTT link refused, next try in %ds", delay)
            return
        if now < self._backoff.get(reason, (0.0, 0.0))[1]:
            return
        await self.open(now)

    async def open(self, now: float) -> None:
        """One attempt. The new link replaces a live one only if it knows more gateways and loses
        none still in use: the keys come from a list a home may be missing from."""
        self._postpone(self._reason() or NO_LINK, now)
        current = self.link
        try:
            fresh = await self._build()
            if fresh is None or not self._better(fresh):
                return
            # Same client id: the broker would drop one of the two.
            await self.close()
            self.link = fresh
            starting = asyncio.get_running_loop().run_in_executor(None, fresh.start)
            try:
                await asyncio.shield(starting)
            except asyncio.CancelledError:
                # Let the start finish, so that ``close`` really stops what it opened.
                await asyncio.wait({starting})
                raise
        except Exception as err:  # noqa: BLE001 - a listener failure must never break the poll loop
            _LOGGER.warning("danfoss2mqtt: cloud-MQTT link setup failed: %s", type(err).__name__)
            if self.link is not None and self.link is not current:
                await self.close()
            return
        self._attach(fresh)
        _LOGGER.info("danfoss2mqtt: cloud-MQTT link started (%d gateway(s))", len(fresh.gateways))

    def _better(self, fresh: CloudMqttLink) -> bool:
        if self.link is None or self.link.state == STATE_REFUSED:
            return True
        needed = self._gateways()
        now_known, then_known = (needed & set(li.gateways) for li in (self.link, fresh))
        return now_known < then_known

    async def close(self) -> None:
        link, self.link = self.link, None
        if link is None:
            return
        self._attach(None)
        with contextlib.suppress(Exception):
            await asyncio.get_running_loop().run_in_executor(None, link.stop)


async def async_run_bridge(
    config: BridgeConfig,
    *,
    transport: MqttTransport | None = None,
    client: CloudClient | None = None,
    stop_event: asyncio.Event | None = None,
) -> None:
    """Run the ``danfoss2mqtt`` polling + command loop until ``stop_event`` is set."""
    own_transport = transport is None
    if transport is None:
        paho_transport = PahoMqttTransport(
            host=config.mqtt_host,
            port=config.mqtt_port,
            base_topic=config.base_topic,
            username=config.mqtt_username,
            password=config.mqtt_password,
            tls=config.mqtt_tls,
            client_id=config.client_id,
        )
        paho_transport.connect()
        transport = paho_transport

    own_client = client is None
    if client is None:
        if not config.has_cloud_credentials:
            raise ValueError("Danfoss Cloud credentials are required to start the live bridge")
        stored = (
            load_session(config.state_dir, config.username or "", config.device_id)
            if config.state_dir is not None and config.device_id
            else None
        )
        client = CloudClient(
            username=config.username or "",
            password=config.password or "",
            country_code=config.country_code,
            sign_key=config.sign_key or "",
            device_id=config.device_id or generate_device_id(),
            ch_key=config.ch_key or "",
            region=config.region,
            sid=stored.sid if stored else None,
            ecode=stored.ecode if stored else None,
            uid=stored.uid if stored else None,
            partner_identity=stored.partner_identity if stored else None,
            device_label=config.device_label or None,
            space_logins=True,
        )
        if stored is not None:
            _LOGGER.info("danfoss2mqtt: reusing the stored cloud session (no new login)")

    loop = asyncio.get_running_loop()
    refresh_event = asyncio.Event()
    stop = stop_event or asyncio.Event()
    pending_writes: set[asyncio.Task[None]] = set()
    read_backs: dict[str, asyncio.Task[None]] = {}
    commanded: dict[str, list[tuple[float, float]]] = {}
    relay_links = RelayLinks()
    relay_write_lock = asyncio.Lock()
    device_rooms = DeviceRooms()
    sensor_rooms = SensorRooms()
    sensor_write_lock = asyncio.Lock()
    fleet: list[DanfossDevice] = []

    async def _apply_sensor_room(dev: DanfossDevice, raw: Any) -> None:
        # One sensor room write at a time: each is read, written and read back on its own.
        async with sensor_write_lock:
            sensor_ids = [d.id for d in fleet if d.is_sensor]
            read = await write_sensor_room(
                client, daemon.sensor_rooms_gate, sensor_rooms, dev, raw, sensor_ids
            )
            if read is None:
                return
            home_id, home_map = read
            device_rooms.store(home_id, home_map)
            payload = await sensor_rooms.read(client, fleet, device_rooms.merged())
            if payload is not None:
                daemon.publish_sensor_rooms(payload)
            # bridge/rooms' ``sensor`` follows at once (next cycle re-attaches from the map).
            refresh_event.set()

    async def _apply_room_link(dev: DanfossDevice, raw: Any) -> None:
        # One relay linkage write at a time: each is read, written and read back on its own.
        async with relay_write_lock:
            if await write_relay_link(client, daemon, relay_links, dev, raw):
                daemon.publish_relays(relay_links.snapshot())

    def _follow_setpoint(group_id: str, head_id: str, dps: dict[str, int]) -> None:
        # The room's previous follow-up would look for a value no longer asked.
        previous = read_backs.pop(group_id, None)
        if previous is not None:
            previous.cancel()
        # What the late list may still return: the commands of the last minutes on this room.
        now = time.monotonic()
        recent = [(t, at) for t, at in commanded.get(group_id, []) if now - at <= PUSHED_DP_TTL_S]
        earlier = tuple(t for t, _ in recent)
        commanded[group_id] = [*recent, (max(dps.values()) / 10, now)]
        heads = [head_id, *(m for m in daemon.room_members(group_id) if m != head_id)]
        task = asyncio.create_task(read_back_setpoint(client, daemon, heads, dps, earlier))
        read_backs[group_id] = task

        def _done(finished: asyncio.Task[None]) -> None:
            if read_backs.get(group_id) is finished:
                del read_backs[group_id]
            if not finished.cancelled() and finished.exception() is not None:
                _LOGGER.warning("danfoss2mqtt: setpoint read-back stopped unexpectedly")

        task.add_done_callback(_done)

    async def _apply_set(dev: DanfossDevice, payload: dict[str, Any]) -> None:
        if dev.product_id in ICON_PRODUCTS:
            _LOGGER.warning("danfoss2mqtt: /set for %s ignored: Icon is read only", dev.id)
            return
        if dev.is_sensor:
            if SENSOR_ROOM_KEY in payload:
                await _apply_sensor_room(dev, payload[SENSOR_ROOM_KEY])
            other = sorted(k for k in payload if k != SENSOR_ROOM_KEY)
            if other:
                _LOGGER.warning(
                    "danfoss2mqtt: /set field(s) %s for sensor %s ignored: a room sensor only "
                    "takes sensor_room",
                    other,
                    dev.id,
                )
            return
        if dev.is_relay:
            if ROOM_LINK_KEY in payload:
                await _apply_room_link(dev, payload[ROOM_LINK_KEY])
            other = sorted(k for k in payload if k != ROOM_LINK_KEY)
            if other:
                _LOGGER.warning(
                    "danfoss2mqtt: /set field(s) %s for relay %s ignored: a relay only takes "
                    "room_link (its on/off is driven by the linked rooms' heat demand)",
                    other,
                    dev.id,
                )
            return
        applied = False

        # Only the room-level setpoint has a proven path 1a from the cloud (group publish +
        # schedule rewrite); ``async_set_room_setpoint`` resolves the head's room and refuses an
        # isolated one.
        raw_setpoint = payload.get("occupied_heating_setpoint")
        if raw_setpoint is not None:
            if dev.product_id not in WRITE_VERIFIED_PRODUCTS:
                _LOGGER.warning(
                    "danfoss2mqtt: setpoint write not verified for product %s (%s); skipping",
                    dev.product_id,
                    dev.id,
                )
            else:
                try:
                    dps = _group_setpoint_dps(float(raw_setpoint), dev.mode)
                    group_id = await client.async_set_room_setpoint(dev.id, dps)
                    _LOGGER.info(
                        "danfoss2mqtt: setpoint %.1f °C written on room %s in %s mode (head %s)",
                        float(raw_setpoint),
                        group_id,
                        dev.mode,
                        dev.id,
                    )
                    applied = True
                    _follow_setpoint(str(group_id), dev.id, dps)
                except (CloudError, ValueError) as err:
                    _LOGGER.warning("danfoss2mqtt: setpoint write refused for %s: %s", dev.id, err)

        handled: set[str] = set()
        if any(k in SETTING_KEYS for k in payload):
            handled, written = await write_head_settings(client, daemon, dev, payload)
            applied = applied or written

        unsupported = sorted(
            k for k in payload if k in _CLOUD_UNSUPPORTED_SET_KEYS and k not in handled
        )
        if unsupported:
            _LOGGER.warning(
                "danfoss2mqtt: /set field(s) %s for %s have no proven Danfoss cloud path from the "
                "standalone bridge (child lock via Tuya cloud MQTT; window detection, preheat, "
                "external sensor, load balancing and schedule via the local tunnel) - ignored",
                unsupported,
                dev.id,
            )
        unknown = sorted(
            k
            for k in payload
            if k not in _CLOUD_UNSUPPORTED_SET_KEYS
            and k not in _CLOUD_IGNORED_SET_KEYS
            and k != "occupied_heating_setpoint"
        )
        if unknown:
            _LOGGER.debug("danfoss2mqtt: unrecognized /set field(s) %s for %s", unknown, dev.id)

        # Re-poll only after a real write; a no-op must not spin the cloud.
        if applied:
            refresh_event.set()

    def _on_device_set(dev: DanfossDevice, payload: dict[str, Any]) -> None:
        def _spawn() -> None:
            # Keep a strong reference until completion: the loop only weakly references tasks.
            task = asyncio.create_task(_apply_set(dev, payload))
            pending_writes.add(task)
            task.add_done_callback(pending_writes.discard)

        loop.call_soon_threadsafe(_spawn)

    async def _apply_bridge_request(action: str, payload: dict[str, Any]) -> None:
        tx = payload.get("transaction")
        target = payload.get("target")
        if not isinstance(target, dict) or target.get("type") != "room" or not target.get("id"):
            daemon.publish_bridge_response(
                action,
                {
                    "status": "error",
                    "code": "unknown_room",
                    "error": f"{action} requires a room target ({{type: 'room', id: ...}})",
                },
                transaction=tx,
            )
            return
        room_target = {"type": "room", "id": str(target["id"])}
        try:
            if action == "get_schedule":
                data = await client.async_get_schedule(room_target)
            elif action == "set_schedule":
                days = payload.get("days")
                if not isinstance(days, dict):
                    raise ValueError("set_schedule requires a 'days' mapping")
                await client.async_set_schedule_days(room_target, days)
                refresh_event.set()
                data = {"target": room_target, "written": True}
            else:  # restore_schedule
                await client.async_restore_schedule(room_target)
                refresh_event.set()
                data = {"target": room_target, "restored": True}
            daemon.publish_bridge_response(action, {"status": "ok", "data": data}, transaction=tx)
        except ScheduleValidationError as err:
            first = err.errors[0]
            daemon.publish_bridge_response(
                action,
                {
                    "status": "error",
                    "code": first["code"],
                    "error": first["message"],
                    "errors": err.errors,
                    "day": first.get("day"),
                },
                transaction=tx,
            )
        except UnknownTargetError as err:
            daemon.publish_bridge_response(
                action,
                {"status": "error", "code": "unknown_target", "error": str(err)},
                transaction=tx,
            )
        except CloudError as err:
            daemon.publish_bridge_response(
                action,
                {"status": "error", "code": "cloud_refused", "error": str(err)},
                transaction=tx,
            )
        except ValueError as err:
            daemon.publish_bridge_response(
                action,
                {"status": "error", "code": "invalid_request", "error": str(err)},
                transaction=tx,
            )

    def _on_bridge_request(action: str, payload: dict[str, Any]) -> dict[str, Any] | None:
        if action == "refresh":
            loop.call_soon_threadsafe(refresh_event.set)
            return {"refreshed": True}
        if action in ("get_schedule", "set_schedule", "restore_schedule"):

            def _spawn_req() -> None:
                task = asyncio.create_task(_apply_bridge_request(action, payload))
                pending_writes.add(task)
                task.add_done_callback(pending_writes.discard)

            loop.call_soon_threadsafe(_spawn_req)
            return None
        raise ValueError(f"unsupported bridge request: {action}")

    daemon = StandaloneDanfoss2MqttDaemon(
        transport,
        base_topic=config.base_topic,
        on_device_set=_on_device_set,
        on_bridge_request=_on_bridge_request,
    )
    daemon.poll_interval = config.poll_interval  # read.cadence_s of the descriptor's loops
    daemon.stale_after_s = stale_after(config.poll_interval)
    # ``online`` waits for the first read: with the cloud down at start, the states retained on the
    # broker are those of the previous run.
    daemon.start(announce=False)
    announced = False
    memory = FleetMemory()
    last_holidays: dict[str, Any] = {}
    health = ReadHealth(stale_after_s=daemon.stale_after_s, started=time.monotonic())
    incomplete_starts = 0
    # Said once per series of failures: a cloud or network failure, an unexpected error.
    warned = traced = False
    no_rooms = no_holidays = False  # the last read of these gave nothing

    daemon.head_settings_gate = HeadSettingsGate(
        enabled=config.head_settings_writes,
        trial_head=config.head_settings_trial_head or None,
    )
    if config.head_settings_writes:
        _LOGGER.warning(
            "danfoss2mqtt: head setting writes OPEN (%s): child lock, window detection and bounds "
            "go out on the room's group publish (grouped heads) or cloud MQTT (isolated heads)",
            f"trial head {config.head_settings_trial_head} only"
            if config.head_settings_trial_head
            else "every head",
        )
    daemon.relay_links_gate = RelayLinksGate(
        enabled=config.relay_links_writes,
        trial_relay=config.relay_links_trial_relay or None,
    )
    if config.relay_links_writes:
        _LOGGER.warning(
            "danfoss2mqtt: relay room linkage writes OPEN (%s): room_link changes which rooms "
            "drive a boiler relay, i.e. the boiler's heat demand",
            f"trial relay {config.relay_links_trial_relay} only"
            if config.relay_links_trial_relay
            else "every relay",
        )
    daemon.sensor_rooms_gate = SensorRoomsGate(
        enabled=config.sensor_rooms_writes,
        trial_sensor=config.sensor_rooms_trial_sensor or None,
    )
    if config.sensor_rooms_writes:
        _LOGGER.warning(
            "danfoss2mqtt: sensor room writes OPEN (%s): sensor_room puts a room sensor in a "
            "room or takes it out, i.e. what the room's heads regulate on",
            f"trial sensor {config.sensor_rooms_trial_sensor} only"
            if config.sensor_rooms_trial_sensor
            else "every sensor",
        )
    keeper: CloudLinkKeeper | None = None
    keeper_task: asyncio.Task[None] | None = None

    def _push_payload() -> dict[str, Any]:
        at = daemon.last_push_at
        return {
            "state": keeper.state if keeper is not None else "off",
            "last_message": int(at) if at is not None else None,
        }

    def _publish_health() -> None:
        daemon.publish_cloud_health(health.payload(time.monotonic(), _push_payload()))

    if config.cloud_mqtt_listen or config.head_settings_writes:
        # The same link feeds the overlay; it publishes only when head setting writes are open
        # (isolated heads), and stays listen-only otherwise.
        publishing = config.head_settings_writes

        def _attach(link: CloudMqttLink | None) -> None:
            daemon.write_link = link if publishing else None

        keeper = CloudLinkKeeper(
            lambda: build_cloud_mqtt_listener(config, client, daemon, listen_only=not publishing),
            _attach,
            lambda: {d.mesh_id for d in fleet if d.mesh_id and (d.is_head or d.is_sensor)},
        )

        async def _keep_link(keeper: CloudLinkKeeper) -> None:
            shown = keeper.state
            while True:
                await asyncio.sleep(LINK_CHECK_S)
                try:
                    if health.last_ok is None:
                        continue  # the cloud does not answer: no login attempt beside the poll's
                    await keeper.check(time.monotonic())
                    if keeper.state != shown:
                        _publish_health()
                        shown = keeper.state
                except Exception as err:  # noqa: BLE001 - the watch must outlive one bad round
                    _LOGGER.warning(
                        "danfoss2mqtt: cloud-MQTT link check failed: %s", type(err).__name__
                    )

    audit_task: asyncio.Task[None] | None = None
    if config.head_schedule_audit:
        publish_raw = transport.publish
        audit_task = asyncio.create_task(
            async_run_audit(
                client,
                fleet,
                lambda entries: publish_raw(
                    f"{daemon.base_topic}/bridge/head_schedules", json.dumps(entries), retain=True
                ),
                stop,
                config.head_schedule_interval,
            )
        )

    firmware_task: asyncio.Task[None] | None = None
    if config.firmware_interval > 0:
        tracker = FirmwareTracker.load(config.state_dir)
        daemon.firmware = tracker
        if config.state_dir is None:
            _LOGGER.warning(
                "firmware tracking: no state directory, versions are not kept across restarts"
            )

        def _save_firmware() -> None:
            if config.state_dir is not None and not tracker.save(config.state_dir):
                _LOGGER.warning("firmware tracking: could not store the versions seen")

        firmware_task = asyncio.create_task(
            async_run_firmware(
                client,
                fleet,
                tracker,
                publish_gateways=daemon.publish_gateways,
                publish_event=daemon.publish_event,
                save=_save_firmware,
                stop=stop,
                interval=config.firmware_interval,
            )
        )
    else:
        _LOGGER.info("firmware tracking off (firmware_interval = 0)")

    saved: tuple[str | None, str | None] | None = None
    try:
        if keeper is not None:
            await keeper.open(time.monotonic())
            keeper_task = asyncio.create_task(_keep_link(keeper))
        while not stop.is_set():
            try:
                listed = await client.async_list_devices()
                complete = getattr(client, "device_list_complete", True) is not False
                if not complete and (
                    not listed or (not announced and incomplete_starts < START_RETRIES)
                ):
                    incomplete_starts += 1
                    raise CloudError("incomplete device list")
                devices, homes, kept = memory.merge(
                    listed,
                    complete=complete,
                    device_home=_dict_or_none(getattr(client, "device_home", None)),
                )
                if kept:
                    _LOGGER.warning(
                        "danfoss2mqtt: incomplete device list, %d device(s) kept as last read",
                        len(kept),
                    )
                fleet[:] = devices
                rooms = await _build_rooms(client, devices, quiet=no_rooms)
                no_rooms = rooms is None
                head_sensors: dict[str, str] | None = None
                kept_homes = {homes[i] for i in kept if i in homes}
                dev_room_map = await device_rooms.read(client, kept_homes)
                if rooms is not None:
                    rooms = device_rooms.attach(rooms, devices, dev_room_map)
                    head_sensors = isolated_head_sensors(rooms, devices, dev_room_map)
                sensor_payload = await sensor_rooms.read(client, devices, dev_room_map)
                if sensor_payload is not None:
                    daemon.publish_sensor_rooms(sensor_payload, kept=kept)
                holidays = await _build_holidays(client, quiet=no_holidays)
                no_holidays = holidays is None
                if holidays is not None:
                    holidays = {
                        **{g: h for g, h in last_holidays.items() if g in kept_homes},
                        **holidays,
                    }
                    last_holidays = holidays
                relays = await relay_links.read(client, devices)
                daemon.publish_fleet(
                    devices,
                    rooms=rooms,
                    holidays=holidays,
                    device_home=homes,
                    relays=relays,
                    head_sensors=head_sensors,
                    device_rooms=dev_room_map,
                    kept=kept,
                )
                daemon.publish_gateways(devices)
                if health.failures:
                    _LOGGER.info(
                        "danfoss2mqtt: cloud read again after %d failed poll(s)", health.failures
                    )
                warned = traced = False
                health.succeeded(
                    now=time.monotonic(), at=time.time(), kept=len(kept), complete=complete
                )
                if not announced:
                    daemon.announce_online()
                    announced = True
            except Exception as err:  # noqa: BLE001
                reason = failure_reason(err)
                if reason is None and not traced:
                    _LOGGER.exception("danfoss2mqtt: poll cycle failed")
                    traced = True
                elif reason is not None and not warned:
                    _LOGGER.warning(
                        "danfoss2mqtt: could not read the cloud (%s): %s",
                        reason,
                        err if isinstance(err, CloudError) else type(err).__name__,
                    )
                    warned = True
                else:
                    _LOGGER.debug("danfoss2mqtt: poll cycle failed again", exc_info=True)
                health.failed(reason or REASON_CLOUD)
                with contextlib.suppress(Exception):
                    daemon.refresh_freshness()
            try:
                _publish_health()
            except Exception as err:  # noqa: BLE001 - never ends the bridge
                _LOGGER.warning("danfoss2mqtt: bridge/cloud not published: %s", type(err).__name__)

            if own_client:
                saved = _persist_session(config, client, saved)

            refresh_event.clear()
            stop_task = asyncio.create_task(stop.wait())
            refresh_task = asyncio.create_task(refresh_event.wait())
            done, pending = await asyncio.wait(
                {stop_task, refresh_task},
                timeout=max(5, config.poll_interval),
                return_when=asyncio.FIRST_COMPLETED,
            )
            for task in pending:
                task.cancel()
            for task in done:
                task.result()
    finally:
        if firmware_task is not None:
            firmware_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await firmware_task
        if audit_task is not None:
            audit_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await audit_task
        for follow_up in list(read_backs.values()):
            follow_up.cancel()
        if keeper_task is not None:
            keeper_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await keeper_task
        if keeper is not None:
            await keeper.close()
        daemon.stop()
        if own_client:
            await client.async_close()
        if own_transport and isinstance(transport, PahoMqttTransport):
            transport.disconnect()


def _persist_session(
    config: BridgeConfig,
    client: CloudClient,
    saved: tuple[str | None, str | None] | None,
) -> tuple[str | None, str | None] | None:
    """Write the client's session to the state dir when it changed; return what is now saved.

    A failed write is logged (never the content) and retried at the next cycle.
    """
    if config.state_dir is None or not (config.username and config.device_id):
        return saved
    session = client.session
    current = (session.get("sid"), session.get("ecode"))
    if current == saved or not all(current):
        return saved
    if save_session(
        config.state_dir, config.username, config.device_id, session, client.mqtt_identity
    ):
        if saved is not None:
            _LOGGER.info("danfoss2mqtt: cloud session changed, stored again")
        return current
    _LOGGER.warning("danfoss2mqtt: could not store the cloud session in %s", config.state_dir)
    return saved


def load_bridge_config(
    args: argparse.Namespace,
    options_path: str | Path | None = None,
) -> BridgeConfig:
    """Build ``BridgeConfig`` from HA Add-on ``options.json``, env vars, and CLI args."""
    opts: dict[str, Any] = {}
    path = options_path or getattr(args, "options", None)
    if path:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            opts = raw

    def _pick(arg_name: str, opt_key: str, env_key: str, default: Any = None) -> Any:
        cli_val = getattr(args, arg_name, None)
        if cli_val is not None:
            return cli_val
        if opts.get(opt_key) not in (None, ""):
            return opts[opt_key]
        env_val = os.environ.get(env_key)
        if env_val not in (None, ""):
            return env_val
        return default

    username = _pick("username", "username", "DANFOSS_USERNAME")
    password = _pick("password", "password", "DANFOSS_PASSWORD")
    sign_key = _pick("sign_key", "sign_key", "DANFOSS_SIGN_KEY")
    ch_key = _pick("ch_key", "ch_key", "DANFOSS_CH_KEY")
    device_id = _pick("device_id", "device_id", "DANFOSS_DEVICE_ID")
    state_dir: Path | None = None
    if username and password:
        # The same for every install of the app: typed only if Danfoss ever changes them.
        sign_key = sign_key or app_sign_key()
        ch_key = ch_key or derive_ch_key()
        if path:
            state_dir = Path(path).resolve().parent
        elif os.environ.get("DANFOSS_STATE_DIR"):
            state_dir = Path(os.environ["DANFOSS_STATE_DIR"])
        else:
            state_dir = Path.home() / ".danfoss2mqtt"
        if not device_id:
            device_id = ensure_device_id(state_dir)

    return BridgeConfig(
        mqtt_host=str(_pick("mqtt_host", "mqtt_host", "DANFOSS_MQTT_HOST", "localhost")),
        mqtt_port=int(_pick("mqtt_port", "mqtt_port", "DANFOSS_MQTT_PORT", 1883)),
        mqtt_username=_pick("mqtt_username", "mqtt_username", "DANFOSS_MQTT_USERNAME"),
        mqtt_password=_pick("mqtt_password", "mqtt_password", "DANFOSS_MQTT_PASSWORD"),
        mqtt_tls=bool(_pick("mqtt_tls", "mqtt_tls", "DANFOSS_MQTT_TLS", False)),
        base_topic=str(_pick("base_topic", "base_topic", "DANFOSS_BASE_TOPIC", "danfoss2mqtt")),
        username=username,
        password=password,
        country_code=str(_pick("country_code", "country_code", "DANFOSS_COUNTRY_CODE", "33")),
        region=str(_pick("region", "region", "DANFOSS_REGION", "eu")),
        sign_key=sign_key,
        device_id=device_id,
        ch_key=ch_key,
        state_dir=state_dir,
        device_label=str(
            _pick("device_label", "device_label", "DANFOSS_DEVICE_LABEL", "danfoss2mqtt")
        ).strip(),
        poll_interval=int(
            _pick("poll_interval", "poll_interval", "DANFOSS_POLL_INTERVAL", DEFAULT_POLL_INTERVAL)
        ),
        cloud_mqtt_listen=bool(
            _pick("cloud_mqtt_listen", "cloud_mqtt_listen", "DANFOSS_CLOUD_MQTT_LISTEN", False)
        ),
        head_settings_writes=_truthy(
            _pick(
                "head_settings_writes",
                "head_settings_writes",
                "DANFOSS_HEAD_SETTINGS_WRITES",
                False,
            )
        ),
        head_settings_trial_head=(
            str(
                _pick(
                    "head_settings_trial_head",
                    "head_settings_trial_head",
                    "DANFOSS_HEAD_SETTINGS_TRIAL_HEAD",
                    "",
                )
            ).strip()
            or None
        ),
        relay_links_writes=_truthy(
            _pick(
                "relay_links_writes",
                "relay_links_writes",
                "DANFOSS_RELAY_LINKS_WRITES",
                False,
            )
        ),
        relay_links_trial_relay=(
            str(
                _pick(
                    "relay_links_trial_relay",
                    "relay_links_trial_relay",
                    "DANFOSS_RELAY_LINKS_TRIAL_RELAY",
                    "",
                )
            ).strip()
            or None
        ),
        sensor_rooms_writes=_truthy(
            _pick(
                "sensor_rooms_writes",
                "sensor_rooms_writes",
                "DANFOSS_SENSOR_ROOMS_WRITES",
                False,
            )
        ),
        sensor_rooms_trial_sensor=(
            str(
                _pick(
                    "sensor_rooms_trial_sensor",
                    "sensor_rooms_trial_sensor",
                    "DANFOSS_SENSOR_ROOMS_TRIAL_SENSOR",
                    "",
                )
            ).strip()
            or None
        ),
        head_schedule_audit=_truthy(
            _pick(
                "head_schedule_audit",
                "head_schedule_audit",
                "DANFOSS_HEAD_SCHEDULE_AUDIT",
                False,
            )
        ),
        head_schedule_interval=int(
            _pick(
                "head_schedule_interval",
                "head_schedule_interval",
                "DANFOSS_HEAD_SCHEDULE_INTERVAL",
                DEFAULT_AUDIT_INTERVAL,
            )
        ),
        firmware_interval=int(
            _pick(
                "firmware_interval",
                "firmware_interval",
                "DANFOSS_FIRMWARE_INTERVAL",
                DEFAULT_FIRMWARE_INTERVAL,
            )
        ),
    )


def _dict_or_none(value: Any) -> dict[str, str] | None:
    return value if isinstance(value, dict) else None


def _truthy(value: Any) -> bool:
    """An option read from JSON, the CLI or the environment: a real boolean, or a true-ish string
    ("1", "true", "yes", "on"). Anything else is False: a write gate never opens by accident."""
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ("1", "true", "yes", "on")


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="danfoss2mqtt",
        description="Standalone Danfoss Ally -> Mosquitto (Zigbee2MQTT dialect) bridge daemon.",
    )
    parser.add_argument(
        "--options",
        default=os.environ.get("DANFOSS_OPTIONS_FILE"),
        help="Path to Home Assistant Add-on options.json (optional)",
    )
    parser.add_argument("--mqtt-host", default=None, help="Mosquitto broker hostname")
    parser.add_argument("--mqtt-port", type=int, default=None, help="Mosquitto broker port")
    parser.add_argument("--mqtt-username", default=None, help="Mosquitto username")
    parser.add_argument("--mqtt-password", default=None, help="Mosquitto password")
    parser.add_argument("--mqtt-tls", action="store_true", default=None, help="Enable MQTT TLS")
    parser.add_argument(
        "--base-topic", default=None, help="Base MQTT topic (default: danfoss2mqtt)"
    )
    parser.add_argument(
        "--poll-interval",
        type=int,
        default=None,
        help="Cloud poll interval in seconds (default: 60)",
    )
    parser.add_argument(
        "--cloud-mqtt-listen",
        dest="cloud_mqtt_listen",
        action="store_true",
        default=None,
        help="Open a listen-only Tuya cloud-MQTT link so the heads' pushes feed their read state",
    )
    parser.add_argument(
        "--head-settings-writes",
        dest="head_settings_writes",
        action="store_true",
        default=None,
        help="Write head settings (child lock, window detection, bounds) on proven channels",
    )
    parser.add_argument(
        "--head-settings-trial-head",
        dest="head_settings_trial_head",
        default=None,
        help="Confine head setting writes to this one head (device id): supervised first write",
    )
    parser.add_argument(
        "--relay-links-writes",
        dest="relay_links_writes",
        action="store_true",
        default=None,
        help="Link / unlink rooms to boiler relays (room_link): changes the boiler's heat demand",
    )
    parser.add_argument(
        "--relay-links-trial-relay",
        dest="relay_links_trial_relay",
        default=None,
        help="Confine relay linkage writes to this one relay (device id): supervised first write",
    )
    parser.add_argument(
        "--sensor-rooms-writes",
        dest="sensor_rooms_writes",
        action="store_true",
        default=None,
        help="Put room sensors in rooms / take them out (sensor_room): changes what the room's "
        "heads regulate on",
    )
    parser.add_argument(
        "--sensor-rooms-trial-sensor",
        dest="sensor_rooms_trial_sensor",
        default=None,
        help="Confine sensor room writes to this one sensor (device id): supervised first write",
    )
    parser.add_argument(
        "--head-schedule-audit",
        dest="head_schedule_audit",
        action="store_true",
        default=None,
        help="Read one head's weekly schedule through the local tunnel per period, read-only "
        "(bridge/head_schedules; needs the 'local' extra)",
    )
    parser.add_argument(
        "--head-schedule-interval",
        dest="head_schedule_interval",
        type=int,
        default=None,
        help=f"Seconds between two head reads (default: {DEFAULT_AUDIT_INTERVAL}, min 60)",
    )
    parser.add_argument(
        "--firmware-interval",
        dest="firmware_interval",
        type=int,
        default=None,
        help=f"Seconds between two firmware reads of the gateways (default: "
        f"{DEFAULT_FIRMWARE_INTERVAL}, min 3600; 0 = off). Read only",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate configuration and exit without connecting",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for ``danfoss2mqtt``."""
    args = build_arg_parser().parse_args(argv)
    config = load_bridge_config(args)
    _LOGGER.info(
        "danfoss2mqtt configured for broker %s:%d (topic %s, poll=%ds)",
        config.mqtt_host,
        config.mqtt_port,
        config.base_topic,
        config.poll_interval,
    )
    if args.dry_run or not config.has_cloud_credentials:
        return 0

    async def _run_with_signals() -> None:
        stop_event = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, stop_event.set)
        await async_run_bridge(config, stop_event=stop_event)

    asyncio.run(_run_with_signals())
    return 0
