"""Head <-> cloud weekly-schedule divergence (read-only): the bridge-side reader and the verdict.

The cloud can show a schedule a head never received (roadmap §2.2): an isolated head ran a flat
21 °C week while the app showed a weekday schedule, and rooms showed a holiday in the cloud while
their heads kept heating. Only a read of the head itself, through the local tunnel, shows it.

Two halves, both free of Home Assistant:

- **Bridge side** (``danfoss2mqtt``): ``HeadScheduleAudit`` reads ONE head per step through the
  tunnel (standard attributes + the seven days: eight frames, nothing written) and, in the same
  step, the cloud schedule of the same target (its room for a grouped head, the head itself for an
  isolated one). It returns one entry for the retained ``bridge/head_schedules`` topic
  (``ha-danfoss-ally`` ``docs/architecture/companion-contract.md`` §3).
- **Companion side**: ``compare_entry`` turns one entry into a verdict (match, differs, holiday
  applied or not, skipped, unknown) that the integration turns into a Repairs issue.

The bridge publishes facts only; the verdict is computed where the repair is raised, so a change of
rule needs no bridge release. Nothing here writes to a head, a gateway or the cloud.
"""

from __future__ import annotations

import asyncio
import contextlib
import importlib.util
import logging
import time
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any

from .keys import async_fetch_gateway_keys
from .local import tunnel

_LOGGER = logging.getLogger(__name__)

# Contract day keys (``schedule.DAYS``) <-> the tunnel's full day names.
DAYS: tuple[str, ...] = ("mon", "tue", "wed", "thu", "fri", "sat", "sun")
_TUNNEL_DAY = dict(zip(DAYS, tunnel.WEEKDAYS, strict=True))

# Setpoint tolerance (°C): the cloud carries tenths, the head hundredths.
TOLERANCE = 0.25
# Cloud modes in which the head is meant to run the cloud's weekly schedule.
SCHEDULE_MODES = frozenset({"at_home", "leaving_home"})
HOLIDAY_MODES = frozenset({"holiday", "holiday_sat"})
# Zigbee attribute 0x0030 (setpoint change source): 2 = externally (an override, as a holiday).
SOURCE_EXTERNAL = 2

STATUS_OK = "ok"
STATUS_UNREADABLE = "unreadable"

VERDICT_MATCH = "match"
VERDICT_DIFFERS = "differs"
VERDICT_HOLIDAY = "holiday"
VERDICT_HOLIDAY_NOT_APPLIED = "holiday_not_applied"
VERDICT_SKIPPED = "skipped"
VERDICT_UNKNOWN = "unknown"

# After a home holiday ends, the gateway pushes the real week back within about an hour (seen
# 2026-12-21): a head read before the end plus this grace is not judged against the ended holiday.
HOLIDAY_END_GRACE = timedelta(hours=2)

# Bridge pacing: one head per step. 15 minutes by default, so a site of ~90 heads is read once a
# day; never faster than 60 s.
DEFAULT_AUDIT_INTERVAL = 900
MIN_AUDIT_INTERVAL = 60

Segment = tuple[int, float]  # (start minute, °C), the setpoint until the next segment


# --- normalisation (pure) ---------------------------------------------------------------------


def _minutes(hhmm: str) -> int:
    h, _, m = str(hhmm).partition(":")
    return int(h) * 60 + int(m)


def _merge(segments: Iterable[Segment]) -> list[Segment]:
    out: list[Segment] = []
    for start, c in segments:
        if out and out[-1][0] == start:
            out[-1] = (start, c)
        elif out and abs(out[-1][1] - c) < 1e-9:
            continue
        else:
            out.append((start, c))
    # A later same-minute overwrite can leave two equal neighbours: merge them again.
    merged: list[Segment] = []
    for seg in out:
        if merged and abs(merged[-1][1] - seg[1]) < 1e-9:
            continue
        merged.append(seg)
    return merged


def head_week_segments(days: dict[str, list[dict[str, Any]]]) -> dict[str, list[Segment]] | None:
    """A head's week (contract day -> transitions ``[{h, c}]``) -> per-day setpoint segments.

    A day whose first transition is after 00:00 starts on the setpoint the previous day ended on
    (the week wraps: Monday follows Sunday), which is how the head runs it. ``None`` if a day is
    missing or the whole week has no transition: nothing to compare then.
    """
    if any(not isinstance(days.get(d), list) for d in DAYS):
        return None
    ordered = {d: sorted(days[d], key=lambda t: _minutes(t["h"])) for d in DAYS}
    if not any(ordered.values()):
        return None
    out: dict[str, list[Segment]] = {}
    for i, d in enumerate(DAYS):
        segs: list[Segment] = [(_minutes(t["h"]), float(t["c"])) for t in ordered[d]]
        if not segs or segs[0][0] != 0:
            carry: float | None = None
            for k in range(1, 8):  # the last setpoint of the closest earlier day with one
                prev = ordered[DAYS[(i - k) % 7]]
                if prev:
                    carry = float(prev[-1]["c"])
                    break
            segs.insert(0, (0, carry if carry is not None else segs[0][1]))
        out[d] = _merge(segs)
    return out


def cloud_day_segments(
    ranges: list[dict[str, str]], comfort: float, setback: float
) -> list[Segment]:
    """A cloud day (comfort slots ``[{start, end}]``) -> setpoint segments, setback outside."""
    segs: list[Segment] = [(0, float(setback))]
    for r in sorted(ranges or [], key=lambda x: _minutes(x["start"])):
        start, end = _minutes(r["start"]), _minutes(r["end"])
        segs.append((start, float(comfort)))
        if end < 1440:
            segs.append((end, float(setback)))
    return _merge(segs)


def segments_equal(a: list[Segment], b: list[Segment], tol: float = TOLERANCE) -> bool:
    return len(a) == len(b) and all(
        x[0] == y[0] and abs(x[1] - y[1]) <= tol for x, y in zip(a, b, strict=True)
    )


def describe(segments: list[Segment]) -> str:
    """``00:00 17 · 08:00 20 · 18:00 17`` — short and readable, for the repair text."""
    return " · ".join(f"{m // 60:02d}:{m % 60:02d} {c:g}" for m, c in segments)


def summarize_days(by_day: dict[str, str]) -> str:
    """``{mon: x, tue: x, sat: y}`` -> ``mon, tue: x; sat: y`` (days sharing a value grouped)."""
    groups: dict[str, list[str]] = {}
    for d in DAYS:
        if d in by_day:
            groups.setdefault(by_day[d], []).append(d)
    return "; ".join(f"{', '.join(days)}: {value}" for value, days in groups.items())


def _local(dt: datetime) -> datetime:
    return dt if dt.tzinfo is not None else dt.astimezone()


def parse_time(value: Any) -> datetime | None:
    """An ISO 8601 string, or an epoch in seconds or milliseconds -> aware datetime, else None.

    A naive time is taken as local time.
    """
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, datetime):
        return _local(value)
    if isinstance(value, (int, float)) or (isinstance(value, str) and value.strip().isdigit()):
        n = float(value)
        if n > 1e11:
            n /= 1000
        if n > 1e9:
            return datetime.fromtimestamp(n, tz=UTC)
        return None
    if isinstance(value, str):
        try:
            return _local(datetime.fromisoformat(value.strip()))
        except ValueError:
            return None
    return None


def holiday_end(detail: Any) -> datetime | None:
    """The end of a holiday from a ``vacation.detail`` record, parsed defensively. None if unknown.

    The record's shape is cloud-defined (seen: ``startDate, startTime, endDate, endTime``): an
    epoch in any end field, or a date (``YYYY-MM-DD``, ``YYYY/MM/DD``, ``YYYYMMDD``,
    ``DD/MM/YYYY``) with an optional ``HH:MM`` time, taken as local time.
    """
    if not isinstance(detail, dict):
        return None
    for key in ("endTime", "endDate", "end", "endTs", "endTimestamp"):
        epoch = detail.get(key)
        numeric = isinstance(epoch, (int, float)) or (isinstance(epoch, str) and epoch.isdigit())
        if numeric and (dt := parse_time(epoch)) is not None:
            return dt
    date = detail.get("endDate")
    if not isinstance(date, str) or not date.strip():
        return None
    time_s = detail.get("endTime")
    hhmm = time_s.strip() if isinstance(time_s, str) and ":" in time_s else "00:00"
    for fmt in ("%Y-%m-%d", "%Y/%m/%d", "%Y%m%d", "%d/%m/%Y"):
        try:
            day = datetime.strptime(date.strip(), fmt)
        except ValueError:
            continue
        try:
            h, _, m = hhmm.partition(":")
            return _local(day.replace(hour=int(h), minute=int(m[:2] or 0)))
        except ValueError:
            return _local(day)
    return None


# --- verdict (pure, Companion side) -----------------------------------------------------------


@dataclass
class Verdict:
    """What one ``bridge/head_schedules`` entry says about a head."""

    status: str
    reason: str = ""
    days: list[str] = field(default_factory=list)  # days that differ
    head: dict[str, str] = field(default_factory=dict)  # day -> head's day, described
    cloud: dict[str, str] = field(default_factory=dict)  # day -> cloud's day, described
    preheat_differs: bool | None = None  # None: one side unknown
    head_preheat: bool | None = None
    cloud_preheat: bool | None = None


def _obj(v: Any) -> dict[str, Any]:
    return v if isinstance(v, dict) else {}


def _num(v: Any) -> float | None:
    if isinstance(v, bool) or v is None:
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def _peak(week: dict[str, list[Segment]]) -> float:
    return max(c for segs in week.values() for _, c in segs)


def _peak_until(week: dict[str, list[Segment]], start: datetime, end: datetime) -> float | None:
    """The highest setpoint the week holds from ``start`` to ``end``. None if ``end`` is not after.

    ``week`` is a rolling one: each weekday is its next date on or after ``start``. Both times are
    local wall clock (naive), at most 7 days apart, so a clock change shifts nothing.
    """
    peak: float | None = None
    day = start.date()
    while day <= end.date():
        lo = start.hour * 60 + start.minute if day == start.date() else 0
        hi = end.hour * 60 + end.minute if day == end.date() else 1440
        segs = week[DAYS[day.weekday()]]
        stops = [s for s, _ in segs[1:]] + [1440]
        for (seg_start, c), seg_stop in zip(segs, stops, strict=True):
            if seg_start < hi and seg_stop > lo and lo < hi:
                peak = c if peak is None else max(peak, c)
        day += timedelta(days=1)
    return peak


def _holiday_kept(
    week: dict[str, list[Segment]],
    head: dict[str, Any],
    temperature: float,
    read_at: datetime | None,
    end: datetime | None,
) -> bool | None:
    """The head holds the holiday: an override at that temperature, or never above it until its end.

    The gateway pushes a rolling week: within 7 days of the holiday's end, the days after it
    already hold the normal week (seen 2026-12-28). So only what falls between the read and the end
    is judged. The whole week is, when the end is unknown or a week or more away. ``None``: the
    week goes above the holiday and nothing says whether it does so before the end (head read after
    it, or at an unknown time).
    """
    if (
        head.get("setpoint_source") == SOURCE_EXTERNAL
        and (cur := _num(head.get("current_setpoint"))) is not None
        and abs(cur - temperature) <= TOLERANCE
    ):
        return True
    limit = temperature + TOLERANCE
    if _peak(week) <= limit:
        return True
    if end is None:
        return False
    if read_at is None:
        return None
    # Each instant converted on its own: the two may be on either side of a clock change.
    start_local = read_at.astimezone().replace(tzinfo=None)
    end_local = end.astimezone().replace(tzinfo=None)
    if end_local - start_local >= timedelta(days=7):
        return False
    peak = _peak_until(week, start_local, end_local)
    return None if peak is None else peak <= limit


def _preheat(verdict: Verdict, head: dict[str, Any], cloud: dict[str, Any]) -> Verdict:
    # Against the cloud's DP 1 (the preheat setting it holds and pulls the head back to overnight,
    # docs/preheat.md), not DP 172 (a mirror of 0x0025 that moves with the head).
    hp, cp = head.get("preheat"), cloud.get("preheat_setting")
    verdict.head_preheat = hp if isinstance(hp, bool) else None
    verdict.cloud_preheat = cp if isinstance(cp, bool) else None
    if verdict.head_preheat is not None and verdict.cloud_preheat is not None:
        verdict.preheat_differs = verdict.head_preheat != verdict.cloud_preheat
    return verdict


def compare_entry(
    entry: Any, home_holiday: dict[str, Any] | None = None, now: datetime | None = None
) -> Verdict:
    """Verdict for one ``bridge/head_schedules`` entry.

    - ``unknown``: the head was not read (``unreadable``), a day is missing, or the cloud side
      lacks what the comparison needs. Never a guess: the caller neither raises nor clears.
    - Holiday. The home's vacation plan (``home_holiday``, from ``bridge/holidays``) is the real
      lever. The device's DP 2 ``holiday`` is only a label (R5), and a device record can stay
      frozen for days. So a **known** home record (``active`` a bool) wins over the label:
      - Home holiday active, label ``holiday``/``holiday_sat``: the head is held to the holiday, not
        to its week. It is ``holiday`` if it keeps it: an override 0x0030 = externally at the
        holiday setpoint, or a week never above it (the flat week the gateway pushes). Otherwise
        it is ``holiday_not_applied``. The head's week is a rolling one, so in the last 7 days
        only what falls between ``read_at`` and ``home_holiday["end"]`` (local time) is judged:
        the days after the end already hold the normal week. With the end unknown, the whole week
        is judged. A head read after the end while the record still says active is ``unknown``.
      - Home holiday active, any other label: a head that keeps it is ``holiday``. Any other head
        is compared with its week as usual. The rooms a holiday covers are not known, so a room
        left out of it is not flagged.
      - Home holiday known ended: the label is ignored. The head is compared with the cloud's week
        (comfort/setback), and a head still on a holiday-like week is ``differs`` ("holiday
        ended, head still on holiday week"). With no usable cloud week: ``unknown``, never
        ``holiday``.
      - Timing. ``home_holiday["end"]`` is when the holiday ended. A head read before that end
        plus ``HOLIDAY_END_GRACE`` (2 h, the gateway's push back) is ``unknown`` ("read before
        the holiday ended"): its week was right when it was read. An ended holiday whose end is
        unknown while its record is there (``home_holiday["record"]``) makes a holiday-like week
        ``unknown`` too, never a false alarm. With no record at all, no holiday is known: a
        holiday-like week is an ordinary drift.
      - No home record known (older bridge): the label alone decides, as in the first case.
    - Schedule modes (``at_home`` / ``leaving_home``): per day, the head's setpoint segments
      against the cloud's slots at the cloud's comfort/setback (``match`` / ``differs``). The
      setpoints are compared, not just the slots: a flat 21 °C day has no slot and still differs
      from a 17/20 day.
    - Any other cloud mode (manual, pause, off…): ``skipped``, the cloud holds no week to follow.

    A head whose ``0x0025`` bit 0 is off (no schedule running, R6) is ``differs`` in a schedule
    mode even if its stored week equals the cloud's: it does not run it.

    Preheat (0x0025 bit 1 against the cloud's DP 1 preheat setting, which a tunnel-only write is
    pulled back to overnight) is compared alongside whenever both sides are known, whatever the
    schedule verdict.
    """
    if not isinstance(entry, dict) or entry.get("status") != STATUS_OK:
        return Verdict(VERDICT_UNKNOWN, "not read")
    head: dict[str, Any] = _obj(entry.get("head"))
    cloud: dict[str, Any] = _obj(entry.get("cloud"))
    days: dict[str, Any] = _obj(head.get("days"))
    try:
        week = head_week_segments(days)
    except (KeyError, TypeError, ValueError):
        week = None
    if week is None:
        return _preheat(Verdict(VERDICT_UNKNOWN, "head week incomplete"), head, cloud)

    mode = cloud.get("mode")
    holiday_temp = _num(cloud.get("holiday_setpoint"))
    if holiday_temp is None and home_holiday:
        holiday_temp = _num(home_holiday.get("temperature"))
    home_active = home_holiday.get("active") if home_holiday else None
    home_known = isinstance(home_active, bool)
    ended = home_known and not home_active
    holiday_until = parse_time(home_holiday.get("end")) if home_holiday else None
    read_at = parse_time(entry.get("read_at"))
    end = holiday_until
    if ended and end is not None and end <= (now or datetime.now(UTC)):
        if read_at is None or read_at < end + HOLIDAY_END_GRACE:
            return _preheat(Verdict(VERDICT_UNKNOWN, "read before the holiday ended"), head, cloud)
    else:
        end = None
    if mode in HOLIDAY_MODES and not ended:
        if holiday_temp is None:
            return _preheat(Verdict(VERDICT_UNKNOWN, "holiday setpoint unknown"), head, cloud)
        kept: bool | None = _holiday_kept(week, head, holiday_temp, read_at, holiday_until)
        if kept is None:
            reason = "head not read before the holiday's end"
            return _preheat(Verdict(VERDICT_UNKNOWN, reason), head, cloud)
        status = VERDICT_HOLIDAY if kept else VERDICT_HOLIDAY_NOT_APPLIED
        v = Verdict(status, f"holiday at {holiday_temp:g} °C")
        if status == VERDICT_HOLIDAY_NOT_APPLIED:
            v.head = {d: describe(week[d]) for d in DAYS}
        return _preheat(v, head, cloud)
    kept = False
    if home_active is True and holiday_temp is not None:
        kept = _holiday_kept(week, head, holiday_temp, read_at, holiday_until)
    if kept:
        return _preheat(
            Verdict(VERDICT_HOLIDAY, f"home holiday at {holiday_temp:g} °C"), head, cloud
        )
    if mode not in SCHEDULE_MODES and not (ended and mode in HOLIDAY_MODES):
        return _preheat(Verdict(VERDICT_SKIPPED, f"cloud mode {mode}"), head, cloud)

    comfort, setback = _num(cloud.get("comfort")), _num(cloud.get("setback"))
    cdays = cloud.get("days")
    if comfort is None or setback is None or not isinstance(cdays, dict):
        return _preheat(Verdict(VERDICT_UNKNOWN, "cloud schedule incomplete"), head, cloud)
    v = Verdict(VERDICT_MATCH)
    pm = head.get("programming_mode")
    if isinstance(pm, int) and not isinstance(pm, bool) and not pm & 1:
        # 0x0025 bit 0 off: the head ignores its stored week (manual, R6). Never a match.
        v.status = VERDICT_DIFFERS
        v.reason = "head not running a schedule"
    for d in DAYS:
        expected = cloud_day_segments(cdays.get(d) or [], comfort, setback)
        if not segments_equal(week[d], expected):
            v.days.append(d)
            v.head[d] = describe(week[d])
            v.cloud[d] = describe(expected)
    if v.days and kept is None:
        # Some days may still be the holiday's, the others the normal week.
        reason = "head not read before the holiday's end"
        return _preheat(Verdict(VERDICT_UNKNOWN, reason), head, cloud)
    if v.days:
        v.status = VERDICT_DIFFERS
        if ended and holiday_temp is not None and _peak(week) <= holiday_temp + TOLERANCE:
            if end is None and home_holiday and home_holiday.get("record"):
                return _preheat(Verdict(VERDICT_UNKNOWN, "holiday end unknown"), head, cloud)
            if end is not None:
                v.reason = "holiday ended, head still on holiday week"
        v.reason = v.reason or "schedule differs"
    return _preheat(v, head, cloud)


# --- bridge side: the reader ------------------------------------------------------------------


def read_head_week(link: Any, dev_id: str, node_id: str) -> dict[str, Any] | None:
    """One head's standard attributes and seven days through the tunnel. Read-only.

    Eight frames (one ``ATTRS_STD`` read + one per day); the Danfoss attribute frames are not
    sent. ``None`` as soon as one read gets no answer: a partial week is not a week.
    """
    attrs = tunnel.read_standard(link, dev_id, node_id)
    if attrs is None:
        return None
    days: dict[str, list[dict[str, Any]]] = {}
    for d in DAYS:
        tr = tunnel.read_day(link, dev_id, node_id, _TUNNEL_DAY[d])
        if tr is None:
            return None
        days[d] = tr
    return {
        "days": days,
        "programming_mode": attrs.get("programming_mode"),
        "preheat": attrs.get("preheat"),
        "setpoint_source": attrs.get("setpoint_source"),
        "current_setpoint": attrs.get("current_setpoint"),
    }


def _bool_dp(v: Any) -> bool | None:
    if isinstance(v, bool):
        return v
    if isinstance(v, str) and v.lower() in ("true", "false"):
        return v.lower() == "true"
    return None


def _now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


class HeadScheduleAudit:
    """Round-robin head-schedule audit for ``danfoss2mqtt``: one head per ``step``.

    Read-only and conservative by design (a real install's gateways): one head per step, the link
    opened for that head and closed right after (a held LAN session could lock out another local
    client of the same gateway), standard attributes + seven days only. ``entries`` keeps the last
    entry per head, the payload of the retained ``bridge/head_schedules`` topic.
    """

    def __init__(
        self,
        gateways: dict[str, Any],
        open_link: Callable[[Any], Any] = tunnel.LocalLink,
        clock: Callable[[], str] = _now_iso,
    ) -> None:
        self._gateways = gateways
        self._open_link = open_link
        self._clock = clock
        self._cursor = 0
        self.entries: dict[str, dict[str, Any]] = {}

    def candidates(self, devices: Iterable[Any]) -> list[Any]:
        """Heads the tunnel can reach: a node id and a gateway whose key is known, sorted by id."""
        return sorted(
            (
                d
                for d in devices
                if getattr(d, "is_head", False) and d.node_id and d.mesh_id in self._gateways
            ),
            key=lambda d: d.id,
        )

    def next_head(self, devices: Iterable[Any]) -> Any | None:
        heads = self.candidates(devices)
        if not heads:
            return None
        head = heads[self._cursor % len(heads)]
        self._cursor = (self._cursor + 1) % len(heads)
        return head

    def _read_blocking(self, dev: Any) -> dict[str, Any] | None:
        link = self._open_link(self._gateways[dev.mesh_id])
        try:
            return read_head_week(link, dev.id, dev.node_id)
        finally:
            link.close()

    async def step(self, client: Any, devices: Iterable[Any]) -> dict[str, Any] | None:
        """Read the next head and its cloud schedule; return its entry (also kept in ``entries``).

        ``None`` when no head is reachable. A failed read (tunnel or cloud) gives an
        ``unreadable`` entry: the Companion then neither raises nor clears anything.
        """
        dev = self.next_head(devices)
        if dev is None:
            return None
        t0 = time.monotonic()
        entry: dict[str, Any] = {"name": dev.name, "read_at": self._clock()}
        try:
            head = await asyncio.get_running_loop().run_in_executor(None, self._read_blocking, dev)
        except Exception as err:  # noqa: BLE001 - a gateway down never breaks the bridge loop
            head = None
            entry["error"] = type(err).__name__
        if head is None:
            entry.setdefault("error", "no answer")
            entry["status"] = STATUS_UNREADABLE
        else:
            try:
                entry["cloud"] = await self._cloud_side(client, dev)
                entry["head"] = head
                entry["status"] = STATUS_OK
            except Exception as err:  # noqa: BLE001 - cloud read failed: no verdict this time
                entry["status"] = STATUS_UNREADABLE
                entry["error"] = f"cloud: {type(err).__name__}"
        entry["duration_s"] = round(time.monotonic() - t0, 1)
        self.entries[dev.id] = entry
        return entry

    @staticmethod
    async def _cloud_side(client: Any, dev: Any) -> dict[str, Any]:
        resolved = await client.async_resolve_group(dev.id)
        target = (
            {"type": "room", "id": str(resolved[0])}
            if resolved is not None
            else {"type": "device", "id": dev.id}
        )
        sched = await client.async_get_schedule(target)
        setpoints = dev.setpoints or {}
        return {
            "target": target,
            "days": sched.get("days") or {},
            "comfort": setpoints.get("comfort"),
            "setback": setpoints.get("setback"),
            "holiday_setpoint": setpoints.get("holiday"),
            "mode": dev.mode,
            "preheat": dev.preheat,
            "preheat_setting": _bool_dp((dev.dps or {}).get("1")),
        }


def tinytuya_available() -> bool:
    """True when the ``local`` extra (tinytuya) is installed: the tunnel needs it."""
    return importlib.util.find_spec("tinytuya") is not None


async def async_run_audit(
    client: Any,
    fleet: list[Any],
    publish: Callable[[dict[str, dict[str, Any]]], None],
    stop: asyncio.Event,
    interval: int = DEFAULT_AUDIT_INTERVAL,
    *,
    open_link: Callable[[Any], Any] | None = None,
) -> None:
    """The bridge's audit loop: one head per ``interval`` seconds until ``stop`` is set.

    ``fleet`` is the bridge's live device list (read at each step); ``publish`` receives the whole
    ``entries`` mapping (the retained ``bridge/head_schedules`` payload) after each read. Without
    the ``local`` extra, or without any gateway key, it logs one warning and returns: nothing is
    published, so the Companion raises nothing. A failed step is logged and the loop goes on; it
    never reaches the caller.
    """
    if open_link is None and not tinytuya_available():
        _LOGGER.warning("head schedule audit off: the 'local' extra (tinytuya) is not installed")
        return
    try:
        gateways = await async_fetch_gateway_keys(client)
    except Exception:  # noqa: BLE001
        _LOGGER.warning("head schedule audit off: gateway keys unreadable")
        return
    if not gateways:
        _LOGGER.warning("head schedule audit off: no gateway key")
        return
    audit = HeadScheduleAudit(gateways, open_link=open_link or tunnel.LocalLink)
    period = max(MIN_AUDIT_INTERVAL, int(interval))
    _LOGGER.info(
        "head schedule audit on: one head every %d s (%d gateway(s))", period, len(gateways)
    )
    while not stop.is_set():
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=period)
        if stop.is_set():
            return
        try:
            if await audit.step(client, list(fleet)) is not None:
                publish(dict(audit.entries))
        except Exception:  # noqa: BLE001
            _LOGGER.exception("head schedule audit step failed")
