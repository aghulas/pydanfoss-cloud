"""Shared MQTT transport interface and paho-mqtt wrapper for standalone daemons."""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from typing import Any, Protocol

from .mqtt_client import _new_paho_client

_LOGGER = logging.getLogger(__name__)

AVAIL_ONLINE = "online"
AVAIL_OFFLINE = "offline"


class MqttTransport(Protocol):
    """Minimal MQTT client interface (implemented by paho-mqtt wrapper or test double)."""

    def publish(self, topic: str, payload: str, *, retain: bool = False) -> None: ...

    def subscribe(self, topic: str, callback: Callable[[str, str], None]) -> None: ...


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
