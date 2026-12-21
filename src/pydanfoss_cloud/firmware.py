"""Firmware tracking for the ``danfoss2mqtt`` bridge, read only.

Plan: ``docs/firmware-tracking.md`` §3.3 (B1-B6) in ``ha-danfoss-ally``. The gateways went from
Main Module 5.28.7 to 5.28.10 on 16-17/12/2026 and nothing saw it: nothing read the versions on a
schedule, nothing kept the last one seen, and the one source that logged the wave (the app's
message center) was filtered out. This module closes those three gaps:

- **Poll** (B1): per gateway, one ``m.thing.firmware.upgrade.info.get`` (Main + ZigBee modules,
  ``upgradeStatus``), one ``m.thing.device.product.check.for.updates`` (pending update) and one
  ``smartlife.m.device.sub.list`` (every sub-device's ZigBee ``verSw``). Three requests per gateway,
  **never one per head**, every ``firmware_interval`` (12 h by default), on the bridge's own
  ``CloudClient`` (same session, same request lock as every other read).
- **Memory** (B4): the last versions seen are kept in ``state_dir/firmware.json`` (0600). A version
  that moves gives one ``firmware_changed`` event. A first sighting (first start, new device) only
  seeds: no event. A device missing from a pass keeps its stored value (never "removed").
- **Message center** (B5): one ``smartlife.m.msg.list`` every 30 min, limited to the firmware
  messages (``msgType`` -1, ``msgCode`` ``MSG_CENTER_UPGRADE_INFO_*``), with the high-water mark of
  ``messages.MessageMark``. A new one wakes the poll of its gateway at once, and its ``time``
  dates the change (``at``) instead of the poll time. ``read.*`` and ``remove`` are never called.

Read only (plan §3.5): no request here can start an update, change an update policy, or mark a
message read. The RSSI route (``tuya.m.device.upgrade.rssi.info.query``) is not called at all: its
value is a placeholder (-75 with ``supported: false``) on every device of the site.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import re
import tempfile
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any

from .messages import DanfossMessage, MessageMark

_LOGGER = logging.getLogger(__name__)

FIRMWARE_FILE = "firmware.json"
_FORMAT = 1

DEFAULT_FIRMWARE_INTERVAL = 12 * 3600
MIN_FIRMWARE_INTERVAL = 3600
MESSAGE_INTERVAL = 30 * 60
# The first reads wait a little after the bridge starts, so the first fleet poll (which gives the
# gateways) and its publishes go first.
START_DELAY_S = 60.0
# Pause between two gateways of one pass: the reads already go one at a time through the client's
# lock; this only spreads a pass's ~30 requests over half a minute.
GATEWAY_SPACING_S = 1.0
# No gateway in the fleet yet: try again after this.
NO_GATEWAY_RETRY_S = 60.0

MODULE_MAIN = "main"
MODULE_ZIGBEE = "zigbee"

EVENT_FIRMWARE_CHANGED = "firmware_changed"
SOURCE_MESSAGE_CENTER = "message_center"
SOURCE_POLL = "poll"

# Home messages (msgType -1) whose code says a module update completed (docs/message-center.md).
UPGRADE_CODE_PREFIX = "MSG_CENTER_UPGRADE_INFO_"
_MSG_TYPE_HOME = -1

# Fields of a ``check.for.updates`` entry that name a target version: an entry with one of them
# is an update. Without any, with ``upgradeStatus`` 0 and a ``currentVersion``, it is the
# product's current version ("Product Version 1.0.0" on every head), not an update.
_TARGET_FIELDS = frozenset({"version", "upgradeVersion", "targetVersion", "newVersion", "url"})


def _now_iso(ts: float) -> str:
    return datetime.fromtimestamp(ts).astimezone().isoformat(timespec="seconds")


def _version(value: Any) -> str | None:
    if isinstance(value, str) and value.strip():
        return value.strip()
    if isinstance(value, int | float) and not isinstance(value, bool):
        return str(value)
    return None


def module_key(entry: Any) -> str | None:
    """Module of an ``upgrade.info.get`` entry: ``main``, ``zigbee``, another slug, or None.

    ``typeDesc`` decides ("Main Module", "ZigBee Module" on real hardware); ``type`` 0 / 3 is the
    fallback when it is missing. Any other described module keeps a slug of its description, so a
    module not seen yet is tracked rather than dropped.
    """
    if not isinstance(entry, dict):
        return None
    desc = entry.get("typeDesc")
    if isinstance(desc, str) and desc.strip():
        low = desc.strip().lower()
        if low.startswith("main"):
            return MODULE_MAIN
        if low.startswith("zigbee"):
            return MODULE_ZIGBEE
        slug = re.sub(r"[^a-z0-9]+", "_", low).strip("_")
        return slug or None
    kind = entry.get("type")
    if kind == 0:
        return MODULE_MAIN
    if kind == 3:
        return MODULE_ZIGBEE
    return None


def parse_modules(raw: Any) -> tuple[dict[str, str], bool | None]:
    """``upgrade.info.get`` answer -> ({module: current version}, pending).

    ``pending`` is True when any module's ``upgradeStatus`` is present and not 0 (an unknown value
    counts as pending: only 0 has been seen, plan §5), False when every status is 0, None when no
    entry carries a status.
    """
    versions: dict[str, str] = {}
    statuses: list[Any] = []
    for entry in raw if isinstance(raw, list) else []:
        key = module_key(entry)
        ver = _version(entry.get("currentVersion")) if isinstance(entry, dict) else None
        if key and ver:
            versions[key] = ver
        if isinstance(entry, dict) and entry.get("upgradeStatus") is not None:
            statuses.append(entry.get("upgradeStatus"))
    if not statuses:
        return versions, None
    return versions, any(s != 0 for s in statuses)


def is_product_version(entry: Any) -> bool:
    """A ``check.for.updates`` entry that describes the CURRENT version, not an update.

    Recognised by the shape seen on real hardware (heads, 2026-11-18 and 2026-12-21):
    ``currentVersion`` alone, ``upgradeStatus`` 0, no target-version field. Any other shape is
    kept as an update (a real update must never be hidden).
    """
    if not isinstance(entry, dict) or entry.get("upgradeStatus") != 0:
        return False
    return "currentVersion" in entry and not _TARGET_FIELDS & entry.keys()


def updates_pending(raw: Any) -> bool | None:
    """``check.for.updates`` answer -> True if it lists an update, False if not, None if unusable.

    An empty list (gateways, sensors, relays) or only "Product Version" entries (heads) is False.
    """
    if not isinstance(raw, list):
        return None
    return any(not is_product_version(e) for e in raw)


def parse_sub_versions(raw: Any) -> dict[str, str]:
    """``sub.list`` answer -> {sub-device devId: ZigBee ``verSw``}; entries without one are left
    out (no version is ever invented)."""
    out: dict[str, str] = {}
    for entry in raw if isinstance(raw, list) else []:
        if not isinstance(entry, dict):
            continue
        dev_id = entry.get("devId")
        zigbee = (entry.get("moduleMap") or {}).get("zigbee") or {}
        ver = _version(zigbee.get("verSw")) if isinstance(zigbee, dict) else None
        if isinstance(dev_id, str) and dev_id and ver:
            out[dev_id] = ver
    return out


def is_firmware_message(msg: DanfossMessage) -> bool:
    """A message-center message that says a firmware update completed."""
    return msg.msg_type == _MSG_TYPE_HOME and bool(
        msg.code and msg.code.startswith(UPGRADE_CODE_PREFIX)
    )


def message_module(msg: DanfossMessage) -> str | None:
    """Module a firmware message names ("Main Module", "Zigbee module"), None if it names none."""
    text = (msg.content or "").lower()
    if "main module" in text:
        return MODULE_MAIN
    if "zigbee" in text:
        return MODULE_ZIGBEE
    return None


@dataclass(frozen=True, slots=True)
class _UpgradeMessage:
    time: int
    source_id: str | None
    module: str | None


@dataclass
class GatewayRead:
    """What one pass read for one gateway. ``None`` = that read failed (nothing changes)."""

    modules: dict[str, str] | None = None
    modules_pending: bool | None = None
    updates_pending: bool | None = None
    sub_versions: dict[str, str] | None = None

    @property
    def ok(self) -> bool:
        return self.modules is not None or self.sub_versions is not None


@dataclass
class FirmwareTracker:
    """Last firmware versions seen, per device and module, and the message-center mark.

    ``versions`` maps a devId to ``{module: version}`` (a gateway: ``main``, ``zigbee``; a
    sub-device: ``zigbee``, its ``verSw``). ``clock`` gives epoch seconds (injected in tests).
    """

    versions: dict[str, dict[str, str]] = field(default_factory=dict)
    read_ts: dict[str, float] = field(default_factory=dict)
    pending: dict[str, bool | None] = field(default_factory=dict)
    last_change: dict[str, dict[str, Any]] = field(default_factory=dict)
    mark: MessageMark | None = None
    clock: Callable[[], float] = time.time
    _upgrades: list[_UpgradeMessage] = field(default_factory=list)

    # --- versions -----------------------------------------------------------------------------

    def software_build_id(self, dev_id: str) -> str | None:
        """ZigBee version of a sub-device (``software_build_id`` in ``bridge/devices``)."""
        return self.versions.get(dev_id, {}).get(MODULE_ZIGBEE)

    def _change(
        self,
        dev_id: str,
        module: str,
        new: str,
        *,
        name: str | None,
        since: float | None,
        now: float,
    ) -> dict[str, Any] | None:
        """Store ``new`` and return the event when it replaces a different known version."""
        known = self.versions.setdefault(dev_id, {})
        old = known.get(module)
        known[module] = new
        if old is None or old == new:
            return None
        at, source = self._dated(dev_id, module, since, now)
        return {
            "type": EVENT_FIRMWARE_CHANGED,
            "device": dev_id,
            "name": name,
            "module": module,
            "from": old,
            "to": new,
            "at": _now_iso(at),
            "source": source,
        }

    def _dated(
        self, dev_id: str, module: str, since: float | None, now: float
    ) -> tuple[float, str]:
        """When the change happened: the newest firmware message of that device after the
        previous read (and naming that module, when it names one), else the poll time."""
        best: _UpgradeMessage | None = None
        for msg in self._upgrades:
            if msg.source_id != dev_id or msg.time > now:
                continue
            if since is not None and msg.time <= since:
                continue
            if msg.module is not None and msg.module != module:
                continue
            if best is None or msg.time > best.time:
                best = msg
        if best is not None:
            return float(best.time), SOURCE_MESSAGE_CENTER
        return now, SOURCE_POLL

    def apply_gateway(
        self,
        gateway_id: str,
        read: GatewayRead,
        names: dict[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        """Fold one gateway's read into the memory; return the ``firmware_changed`` events."""
        if not read.ok:
            return []
        names = names or {}
        now = self.clock()
        since = self.read_ts.get(gateway_id)
        events: list[dict[str, Any]] = []
        for module, version in sorted((read.modules or {}).items()):
            event = self._change(
                gateway_id, module, version, name=names.get(gateway_id), since=since, now=now
            )
            if event is not None:
                events.append(event)
                self.last_change[gateway_id] = {
                    k: event[k] for k in ("module", "from", "to", "at", "source")
                }
        for dev_id, version in sorted((read.sub_versions or {}).items()):
            event = self._change(
                dev_id, MODULE_ZIGBEE, version, name=names.get(dev_id), since=since, now=now
            )
            if event is not None:
                events.append(event)
        if read.modules is not None or read.updates_pending is not None:
            flags = [f for f in (read.modules_pending, read.updates_pending) if f is not None]
            if flags:
                self.pending[gateway_id] = any(flags)
        self.read_ts[gateway_id] = now
        return events

    # --- message center -----------------------------------------------------------------------

    def note_messages(self, messages: list[DanfossMessage]) -> set[str | None]:
        """Take a fresh ``msg.list``; return the sources of the NEW firmware messages.

        The whole firmware list is kept (it dates a change the poll finds later); "new" is decided
        by the high-water mark, and with no mark yet (first read) the backlog only seeds it.
        """
        firmware = [m for m in messages if is_firmware_message(m)]
        self._upgrades = [_UpgradeMessage(m.time, m.source_id, message_module(m)) for m in firmware]
        if self.mark is None:
            # First read: the backlog only seeds the mark (an empty list seeds it at 0, so the
            # first firmware message ever seen afterwards is new).
            self.mark = MessageMark.of(firmware) or MessageMark(0, frozenset())
            return set()
        fresh = {m.source_id for m in firmware if self.mark.is_new(m)}
        self.mark = self.mark.advance(firmware)
        return fresh

    # --- payload --------------------------------------------------------------------------------

    def gateways_payload(self, devices: Iterable[Any]) -> dict[str, dict[str, Any]]:
        """``bridge/gateways``: per gateway of the fleet, name, online, versions, pending, last
        change, last read. ``None`` where nothing was read yet (never a placeholder)."""
        out: dict[str, dict[str, Any]] = {}
        for dev in devices:
            if getattr(dev, "category", None) != "gateway" or not getattr(dev, "id", None):
                continue
            known = self.versions.get(dev.id, {})
            read = self.read_ts.get(dev.id)
            out[dev.id] = {
                "name": dev.name,
                "online": bool(dev.online),
                "main_version": known.get(MODULE_MAIN),
                "zigbee_version": known.get(MODULE_ZIGBEE),
                "update_pending": self.pending.get(dev.id),
                "last_change": self.last_change.get(dev.id),
                "read_at": _now_iso(read) if read is not None else None,
            }
        return out

    # --- persistence ----------------------------------------------------------------------------

    def as_dict(self) -> dict[str, Any]:
        return {
            "format": _FORMAT,
            "versions": self.versions,
            "read_ts": self.read_ts,
            "pending": self.pending,
            "last_change": self.last_change,
            "mark": self.mark.as_dict() if self.mark is not None else None,
        }

    @classmethod
    def from_dict(cls, raw: Any, *, clock: Callable[[], float] = time.time) -> FirmwareTracker:
        """Tolerant: anything malformed is dropped (the tracker then reseeds it)."""
        tracker = cls(clock=clock)
        if not isinstance(raw, dict) or raw.get("format") != _FORMAT:
            return tracker
        for dev_id, mods in (raw.get("versions") or {}).items():
            if isinstance(dev_id, str) and isinstance(mods, dict):
                clean = {str(k): v for k, v in mods.items() if isinstance(v, str) and v}
                if clean:
                    tracker.versions[dev_id] = clean
        for gw, ts in (raw.get("read_ts") or {}).items():
            if isinstance(ts, int | float) and not isinstance(ts, bool):
                tracker.read_ts[str(gw)] = float(ts)
        for gw, flag in (raw.get("pending") or {}).items():
            if flag is None or isinstance(flag, bool):
                tracker.pending[str(gw)] = flag
        for gw, change in (raw.get("last_change") or {}).items():
            if isinstance(change, dict):
                tracker.last_change[str(gw)] = dict(change)
        tracker.mark = MessageMark.from_dict(raw.get("mark"))
        return tracker

    @classmethod
    def load(
        cls, state_dir: Path | None, *, clock: Callable[[], float] = time.time
    ) -> FirmwareTracker:
        """The stored tracker, or a fresh one (missing or unreadable file: logged, reseeded)."""
        if state_dir is None:
            return cls(clock=clock)
        path = Path(state_dir) / FIRMWARE_FILE
        if not path.exists():
            return cls(clock=clock)
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            _LOGGER.warning("firmware tracking: %s unreadable, starting from scratch", path.name)
            return cls(clock=clock)
        return cls.from_dict(raw, clock=clock)

    def save(self, state_dir: Path | None) -> bool:
        """Write the memory atomically (0600). Returns False, never raises, when it cannot."""
        if state_dir is None:
            return False
        state_dir = Path(state_dir)
        tmp_name: str | None = None
        try:
            state_dir.mkdir(parents=True, exist_ok=True)
            fd, tmp_name = tempfile.mkstemp(dir=state_dir, prefix=".firmware.", suffix=".tmp")
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(self.as_dict(), handle)
            os.chmod(tmp_name, 0o600)
            os.replace(tmp_name, state_dir / FIRMWARE_FILE)
            tmp_name = None
            return True
        except OSError:
            return False
        finally:
            if tmp_name is not None:
                with contextlib.suppress(OSError):
                    os.unlink(tmp_name)


async def async_read_gateway(client: Any, gateway_id: str) -> GatewayRead:
    """The three reads of one gateway; a failed read leaves its part ``None``."""
    read = GatewayRead()
    try:
        read.modules, read.modules_pending = parse_modules(
            await client.async_firmware_modules(gateway_id)
        )
    except Exception:  # noqa: BLE001 - one failed read must not lose the others
        _LOGGER.debug("firmware tracking: module read failed for a gateway", exc_info=True)
    try:
        read.updates_pending = updates_pending(await client.async_firmware_updates(gateway_id))
    except Exception:  # noqa: BLE001
        _LOGGER.debug("firmware tracking: update check failed for a gateway", exc_info=True)
    try:
        read.sub_versions = parse_sub_versions(await client.async_sub_devices(gateway_id))
    except Exception:  # noqa: BLE001
        _LOGGER.debug("firmware tracking: sub-device read failed for a gateway", exc_info=True)
    return read


async def async_firmware_pass(
    client: Any,
    tracker: FirmwareTracker,
    devices: list[Any],
    *,
    only: set[str] | None = None,
    spacing: float = GATEWAY_SPACING_S,
) -> list[dict[str, Any]]:
    """One pass over the gateways of ``devices`` (or the ``only`` ones); return the events."""
    names = {d.id: d.name for d in devices if getattr(d, "id", None)}
    gateways = sorted(d.id for d in devices if getattr(d, "category", None) == "gateway" and d.id)
    if only is not None:
        gateways = [g for g in gateways if g in only]
    events: list[dict[str, Any]] = []
    for i, gw in enumerate(gateways):
        if i and spacing > 0:
            await asyncio.sleep(spacing)
        events.extend(tracker.apply_gateway(gw, await async_read_gateway(client, gw), names))
    return events


def _guarded(what: str, func: Callable[..., None], *args: Any) -> bool:
    """Run one of the loop's callbacks (publish, save); log a failure and carry on."""
    try:
        func(*args)
    except Exception:  # noqa: BLE001 - a transport or disk error must not end the loop
        _LOGGER.exception("firmware tracking: %s failed, carrying on", what)
        return False
    return True


async def async_run_firmware(
    client: Any,
    fleet: list[Any],
    tracker: FirmwareTracker,
    *,
    publish_gateways: Callable[[], None],
    publish_event: Callable[[dict[str, Any]], None],
    save: Callable[[], None],
    stop: asyncio.Event,
    interval: int = DEFAULT_FIRMWARE_INTERVAL,
    message_interval: float = MESSAGE_INTERVAL,
    start_delay: float | None = None,
    spacing: float | None = None,
) -> None:
    """The bridge's firmware loop (B1 + B5) until ``stop`` is set; never raises to the caller.

    ``fleet`` is the bridge's live device list (its gateways are read at each pass). The message
    center is read first, so a pass can date a change with it; a new firmware message wakes the
    pass of its gateway at once (or of every gateway when its source is not a known gateway).
    """
    period = max(MIN_FIRMWARE_INTERVAL, int(interval))
    start_delay = START_DELAY_S if start_delay is None else start_delay
    spacing = GATEWAY_SPACING_S if spacing is None else spacing
    _LOGGER.info(
        "firmware tracking on: one pass every %d s (3 reads per gateway), message center every "
        "%d s",
        period,
        int(message_interval),
    )
    now = time.monotonic()
    next_msg = now + start_delay
    next_full = now + start_delay
    wake: set[str] = set()  # gateways a new firmware message asks to read now
    wake_all = False  # a new firmware message from a source that is not a known gateway
    while not stop.is_set():
        due = min(next_msg, next_full)
        if wake or wake_all:
            due = time.monotonic()
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=max(0.0, due - time.monotonic()))
        if stop.is_set():
            return
        now = time.monotonic()
        if now >= next_msg:
            next_msg = now + message_interval
            try:
                fresh = tracker.note_messages(await client.async_list_messages())
            except Exception:  # noqa: BLE001
                _LOGGER.warning("firmware tracking: message center unreadable this time")
            else:
                if fresh:
                    _LOGGER.info("firmware tracking: new firmware message(s), reading now")
                    gateways = {d.id for d in fleet if getattr(d, "category", None) == "gateway"}
                    if fresh <= gateways:
                        wake |= {s for s in fresh if s is not None}
                    else:
                        wake_all = True
                _guarded("saving the state", save)
        full = now >= next_full or wake_all
        if not (full or wake):
            continue
        devices = list(fleet)
        if not any(getattr(d, "category", None) == "gateway" for d in devices):
            next_full = now + NO_GATEWAY_RETRY_S
            wake.clear()
            wake_all = False
            continue
        try:
            events = await async_firmware_pass(
                client, tracker, devices, only=None if full else set(wake), spacing=spacing
            )
        except Exception:  # noqa: BLE001
            _LOGGER.exception("firmware tracking: pass failed")
            events = []
        wake.clear()
        wake_all = False
        if full:
            next_full = time.monotonic() + period
        for event in events:
            _LOGGER.warning(
                "firmware tracking: %s, %s module %s -> %s",
                event.get("name") or "a device",
                event["module"],
                event["from"],
                event["to"],
            )
            _guarded("publishing bridge/event", publish_event, event)
        _guarded("publishing bridge/gateways", publish_gateways)
        _guarded("saving the state", save)
