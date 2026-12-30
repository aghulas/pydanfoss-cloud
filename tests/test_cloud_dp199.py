"""Unit tests for the DP 199 cloud-MQTT push decoder and the bridge overlay (``cloud_dp199``).

All frames here are SYNTHETIC: they are built from the public ZCL layout, never captured on real
hardware, and carry no real device identifier. Battery/temperature values are plain measurements.
"""

from __future__ import annotations

import base64
import sys
import threading
from dataclasses import replace

import pytest

from pydanfoss_cloud import cloud_dp199
from pydanfoss_cloud.bridge_daemon import StandaloneDanfoss2MqttDaemon
from pydanfoss_cloud.cloud_dp199 import (
    PUSHED_DP_TTL_S,
    HeadOverlay,
    decode_dp199,
    decode_pushed_dps,
)
from pydanfoss_cloud.decode import DanfossDevice
from pydanfoss_cloud.local import tunnel

# --- synthetic DP 199 frame builders ----------------------------------------------------------

MFR = tunnel.MANUFACTURER  # 0x1246


def _encode_value(typ: int, value: int) -> bytes:
    n = tunnel._LENGTH[typ]
    return bytes([typ]) + int(value).to_bytes(n, "little", signed=typ in tunnel._SIGNED)


def report_frame(
    cluster: int,
    records: list[tuple[int, int, int]],
    *,
    manufacturer: int | None = None,
    seq: int = 0x40,
) -> bytes:
    """ZCL Report Attributes (0x0A). ``records`` = [(attribute, zcl_type, raw_value)]."""
    if manufacturer is not None:
        zcl = bytes([0x04]) + manufacturer.to_bytes(2, "little") + bytes([seq, 0x0A])
    else:
        zcl = bytes([0x00, seq, 0x0A])
    for attr, typ, val in records:
        zcl += attr.to_bytes(2, "little") + _encode_value(typ, val)
    return tunnel.header(cluster) + zcl


def read_response_frame(
    records: list[tuple[int, int, int, int]],
    *,
    cluster: int = tunnel.CLUSTER_THERMOSTAT,
    manufacturer: int | None = None,
    seq: int = 0x40,
) -> bytes:
    """ZCL Read Attributes Response (0x01). ``records`` = [(attribute, status, zcl_type, value)];
    a non-zero status omits the type+value (unsupported attribute)."""
    if manufacturer is not None:
        zcl = bytes([0x04]) + manufacturer.to_bytes(2, "little") + bytes([seq, 0x01])
    else:
        zcl = bytes([0x00, seq, 0x01])
    for attr, status, typ, val in records:
        rec = attr.to_bytes(2, "little") + bytes([status])
        if status == 0:
            rec += _encode_value(typ, val)
        zcl += rec
    return tunnel.header(cluster) + zcl


def b64(frame: bytes) -> str:
    return base64.b64encode(frame).decode()


# --- decode: Report Attributes ----------------------------------------------------------------


def test_report_local_temperature_thermostat() -> None:
    # 0x0000 LocalTemperature, int16 hundredths: 2045 -> 20.45 °C.
    decoded = decode_dp199(report_frame(tunnel.CLUSTER_THERMOSTAT, [(0x0000, 0x29, 2045)]))
    assert decoded is not None
    assert decoded.command == cloud_dp199.CMD_REPORT_ATTRIBUTES
    assert decoded.manufacturer is None
    assert decoded.attributes == {"local_temperature": 20.45}
    assert decoded.raw == {}


def test_report_manufacturer_window_adaptation_load() -> None:
    frame = report_frame(
        tunnel.CLUSTER_THERMOSTAT,
        [
            (0x4000, 0x30, 1),  # window_state enum8 (raw enum kept, not asserted as a bool)
            (0x404D, 0x18, 2),  # adaptation_state bitmap8 -> adaptation_done bit set
            (0x404A, 0x29, -4),  # load_estimate int16 (signed)
        ],
        manufacturer=MFR,
    )
    decoded = decode_dp199(frame)
    assert decoded is not None
    assert decoded.manufacturer == MFR
    assert decoded.attributes["window_state"] == 1
    assert decoded.attributes["adaptation_state"] == 2
    assert decoded.attributes["adaptation_done"] is True
    assert decoded.attributes["load_estimate"] == -4


def test_report_battery_power_cluster_half_percent() -> None:
    # Power cluster 0x0001, 0x0021 BatteryPercentageRemaining in HALF percent: 126 -> 63 %.
    decoded = decode_dp199(report_frame(cloud_dp199.CLUSTER_POWER, [(0x0021, 0x20, 126)]))
    assert decoded is not None
    assert decoded.cluster == cloud_dp199.CLUSTER_POWER
    assert decoded.attributes == {"battery": 63.0}


def test_report_diagnostics_sw_error_to_faults() -> None:
    # Diagnostics cluster 0x0B05, manufacturer, 0x4000 bitmap16: bit 13 set -> E14 (low battery).
    frame = report_frame(
        cloud_dp199.CLUSTER_DIAGNOSTICS, [(0x4000, 0x21, 1 << 13)], manufacturer=MFR
    )
    decoded = decode_dp199(frame)
    assert decoded is not None
    assert "sw_error_code" not in decoded.attributes
    assert [f["code"] for f in decoded.faults] == ["E14"]


def test_report_diagnostics_all_clear() -> None:
    frame = report_frame(cloud_dp199.CLUSTER_DIAGNOSTICS, [(0x4000, 0x21, 0)], manufacturer=MFR)
    decoded = decode_dp199(frame)
    assert decoded is not None
    assert decoded.faults == []


# --- decode: Read Attributes Response (the survey answer seen from the cloud) ------------------


def test_read_attributes_response_programming_mode_and_setpoints() -> None:
    frame = read_response_frame(
        [
            (0x0012, 0, 0x29, 2100),  # current_setpoint hundredths -> 21.0
            (0x0015, 0, 0x29, 500),  # min_setpoint -> 5.0
            (0x0016, 0, 0x29, 3500),  # max_setpoint -> 35.0
            (0x0025, 0, 0x18, 3),  # programming_mode: schedule + preheat
            (0x0030, 0, 0x30, 1),  # setpoint_source: externally
        ]
    )
    decoded = decode_dp199(frame)
    assert decoded is not None
    assert decoded.command == cloud_dp199.CMD_READ_ATTRIBUTES_RESPONSE
    assert decoded.attributes["current_setpoint"] == 21.0
    assert decoded.attributes["min_setpoint"] == 5.0
    assert decoded.attributes["max_setpoint"] == 35.0
    assert decoded.attributes["programming_mode"] == 3
    assert decoded.attributes["preheat"] is True
    assert decoded.attributes["setpoint_source"] == 1


def test_read_response_unsupported_attribute_is_dropped_not_guessed() -> None:
    frame = read_response_frame(
        [(0x0012, 0, 0x29, 2100), (0x0025, 0x86, 0x00, 0)]  # second: UNSUPPORTED_ATTRIBUTE
    )
    decoded = decode_dp199(frame)
    assert decoded is not None
    assert decoded.attributes == {"current_setpoint": 21.0}
    assert "programming_mode" not in decoded.attributes


# --- decode: honesty rules --------------------------------------------------------------------


def test_unknown_attribute_kept_raw_not_named() -> None:
    # 0x0099 is in no table: surfaced raw, hex-keyed, never named/guessed.
    decoded = decode_dp199(report_frame(tunnel.CLUSTER_THERMOSTAT, [(0x0099, 0x20, 5)]))
    assert decoded is not None
    assert decoded.attributes == {}
    assert decoded.raw == {"0x0099": 5}


def test_unhandled_command_returns_none() -> None:
    # A Default Response (0x0B) is neither a read response nor a report: nothing to decode.
    frame = tunnel.header(tunnel.CLUSTER_THERMOSTAT) + bytes([0x00, 0x40, 0x0B, 0x02, 0x00])
    assert decode_dp199(frame) is None


def test_unknown_cluster_surfaces_everything_raw() -> None:
    # A report on a cluster with no naming table: every attribute falls through to raw.
    decoded = decode_dp199(report_frame(0x0402, [(0x0000, 0x29, 123)]))
    assert decoded is not None
    assert decoded.attributes == {}
    assert decoded.raw == {"0x0000": 123}


def test_overlay_apply_to_without_device_fields_returns_same_object() -> None:
    base = DanfossDevice(id="d1", name="Office", category="head")
    overlay = HeadOverlay()
    assert overlay.apply_to(base) is base


def test_poll_control_checkin_returns_none() -> None:
    # Cluster 0x0020 poll control, a cluster-specific command (fc bit 0 set): nothing to read.
    frame = tunnel.header(0x0020) + bytes([0x01, 0x40, 0x00])
    assert decode_dp199(frame) is None


def test_non_zcl_bytes_return_none() -> None:
    assert decode_dp199(b"\x00\x01\x02") is None
    assert decode_dp199("not valid base64 !!!") is None


def test_accepts_base64_string_like_the_channel() -> None:
    frame = report_frame(tunnel.CLUSTER_THERMOSTAT, [(0x0000, 0x29, 2045)])
    assert decode_dp199(b64(frame)) == decode_dp199(frame)


# --- HeadOverlay ------------------------------------------------------------------------------


def test_overlay_merge_projects_device_fields_and_local_attrs() -> None:
    overlay = HeadOverlay()
    changed = overlay.merge(
        decode_dp199(
            read_response_frame(
                [
                    (0x0012, 0, 0x29, 2100),
                    (0x0025, 0, 0x18, 3),
                    (0x0030, 0, 0x30, 1),
                ]
            )
        ),
        now=1000.0,
    )
    assert changed is True
    assert overlay.device_fields["setpoint"] == 21.0
    assert overlay.device_fields["schedule_active"] is True
    assert overlay.device_fields["preheat"] is True
    assert overlay.local_attrs["setpoint_source"] == 1
    assert overlay.updated == 1000.0


def test_overlay_is_opportunistic_quiet_attribute_keeps_previous() -> None:
    overlay = HeadOverlay()
    overlay.merge(
        decode_dp199(report_frame(tunnel.CLUSTER_THERMOSTAT, [(0x0000, 0x29, 2045)])), now=1.0
    )
    overlay.merge(
        decode_dp199(read_response_frame([(0x0012, 0, 0x29, 2100)])),
        now=2.0,
    )
    # The temperature push is not resent by the setpoint frame, but the overlay keeps it.
    assert overlay.device_fields["temperature"] == 20.45
    assert overlay.device_fields["setpoint"] == 21.0
    assert overlay.updated == 2.0


def test_overlay_apply_to_does_not_mutate_base_device() -> None:
    base = DanfossDevice(id="d1", name="Office", category="head", temperature=18.0)
    overlay = HeadOverlay()
    overlay.merge(
        decode_dp199(report_frame(tunnel.CLUSTER_THERMOSTAT, [(0x0000, 0x29, 2045)])), now=1.0
    )
    merged = overlay.apply_to(base)
    assert merged.temperature == 20.45
    assert base.temperature == 18.0  # unchanged
    assert merged is not base


def test_overlay_merge_raw_only_frame_does_not_request_republish() -> None:
    overlay = HeadOverlay()
    changed = overlay.merge(
        decode_dp199(report_frame(tunnel.CLUSTER_THERMOSTAT, [(0x0099, 0x20, 5)])), now=5.0
    )
    assert changed is False
    assert overlay.raw == {"0x0099": 5}
    assert overlay.updated == 5.0  # a raw-only read is still dated


# --- bridge integration -----------------------------------------------------------------------


class _RecordingTransport:
    def __init__(self) -> None:
        self.published: list[tuple[str, str, bool]] = []
        self.subs: dict[str, object] = {}

    def publish(self, topic: str, payload: str, *, retain: bool = False) -> None:
        self.published.append((topic, payload, retain))

    def subscribe(self, topic: str, callback: object) -> None:
        self.subs[topic] = callback


def _head_with_node() -> DanfossDevice:
    return DanfossDevice(
        id="dev_1",
        name="Office",
        category="head",
        product_id="03wvrwpv",
        node_id="abcd",
        online=True,
        temperature=19.0,
        setpoint=20.0,
        mode="at_home",
    )


def _last_state(transport: _RecordingTransport, friendly: str) -> dict[str, object]:
    import json

    payloads = [p for t, p, _ in transport.published if t == f"danfoss2mqtt/{friendly}"]
    assert payloads, f"no state published for {friendly}"
    return json.loads(payloads[-1])


def test_bridge_apply_cloud_push_overlays_and_republishes() -> None:
    transport = _RecordingTransport()
    daemon = StandaloneDanfoss2MqttDaemon(transport)
    daemon.publish_fleet([_head_with_node()])

    frame = read_response_frame(
        [
            (0x0012, 0, 0x29, 2250),  # 22.5 °C
            (0x0025, 0, 0x18, 3),  # schedule + preheat
            (0x0030, 0, 0x30, 1),  # setpoint source: externally
        ]
    )
    updated = daemon.apply_cloud_push("abcd", {"199": b64(frame)})
    assert updated is not None

    state = _last_state(transport, "Office")
    assert state["occupied_heating_setpoint"] == 22.5
    assert state["programming_operation_mode"] == "schedule_with_preheat"
    assert state["setpoint_change_source"] == 1


def test_bridge_apply_cloud_push_ignored_for_unknown_or_empty() -> None:
    transport = _RecordingTransport()
    daemon = StandaloneDanfoss2MqttDaemon(transport)
    daemon.publish_fleet([_head_with_node()])
    before = len(transport.published)

    known = b64(report_frame(0x0201, [(0x0000, 0x29, 1)]))
    raw_only = b64(report_frame(0x0201, [(0x0099, 0x20, 5)]))
    assert daemon.apply_cloud_push("ffff", {"199": known}) is None  # unknown head
    assert daemon.apply_cloud_push("abcd", {"24": 200}) is None  # no DP 199
    assert daemon.apply_cloud_push("abcd", {"199": raw_only}) is None  # nothing surfaced
    assert len(transport.published) == before  # nothing republished


def test_bridge_local_tunnel_attr_wins_over_cloud_push() -> None:
    transport = _RecordingTransport()
    daemon = StandaloneDanfoss2MqttDaemon(transport)
    # A local-tunnel survey already supplied setpoint_source=0 for this head.
    daemon.publish_fleet([_head_with_node()], local_attrs={"dev_1": {"setpoint_source": 0}})

    frame = read_response_frame([(0x0030, 0, 0x30, 1)])  # cloud push says setpoint_source=1
    daemon.apply_cloud_push("abcd", {"199": b64(frame)})

    state = _last_state(transport, "Office")
    # Tunnel (on-demand reader) wins on a key present in both sources.
    assert state["setpoint_change_source"] == 0


# --- live listener adapter (on_cloud_frame) ---------------------------------------------------
# These simulate the ``CloudMqttLink.on_frame(gateway_id, frame)`` callback with a synthetic frame
# object (anything exposing ``.data``), the exact contract a live listen-only link would use. No
# network, no real identifier: the frame is the same base64 DP 199 payload decoded above, wrapped in
# the ``{"cid", "dps"}`` envelope the gateway sends inbound.


class _Frame:
    """Stand-in for ``mqtt_publish.Frame``: only ``.data`` is read by ``on_cloud_frame``."""

    def __init__(self, data: object) -> None:
        self.data = data


def test_on_cloud_frame_routes_push_to_overlay() -> None:
    transport = _RecordingTransport()
    daemon = StandaloneDanfoss2MqttDaemon(transport)
    daemon.publish_fleet([_head_with_node()])

    frame = read_response_frame(
        [
            (0x0012, 0, 0x29, 2250),  # 22.5 °C
            (0x0025, 0, 0x18, 3),  # schedule + preheat
        ]
    )
    # gateway id is carried by the topic, not used for routing; cid routes to the head.
    daemon.on_cloud_frame("gw-xyz", _Frame({"cid": "abcd", "dps": {"199": b64(frame)}}))

    state = _last_state(transport, "Office")
    assert state["occupied_heating_setpoint"] == 22.5
    assert state["programming_operation_mode"] == "schedule_with_preheat"


def test_on_cloud_frame_ignores_frames_without_cid_or_dps() -> None:
    transport = _RecordingTransport()
    daemon = StandaloneDanfoss2MqttDaemon(transport)
    daemon.publish_fleet([_head_with_node()])
    before = len(transport.published)

    known = b64(read_response_frame([(0x0012, 0, 0x29, 2250)]))
    daemon.on_cloud_frame("gw", _Frame(None))  # e.g. a non-dict payload
    daemon.on_cloud_frame("gw", _Frame({"dps": {"199": known}}))  # no cid (not a head report)
    daemon.on_cloud_frame("gw", _Frame({"cid": "abcd"}))  # poll-control check-in: no dps
    daemon.on_cloud_frame("gw", _Frame({"cid": "abcd", "dps": "nope"}))  # dps not a map

    assert len(transport.published) == before  # nothing republished


# --- heating DPs pushed already decoded (3, 162, 170) -------------------------------------------


def test_decode_pushed_dps_reads_the_three_heating_dps() -> None:
    assert decode_pushed_dps({"3": "Heat", "162": True, "170": 82, "24": 195}) == {
        "state": "Heat",
        "heat_request": True,
        "valve_opening": 82.0,
    }
    assert decode_pushed_dps({"3": "NoHeat", "162": False, "170": 0}) == {
        "state": "NoHeat",
        "heat_request": False,
        "valve_opening": 0.0,
    }


@pytest.mark.parametrize(
    "dps",
    [
        {},
        {"24": 195},
        {"3": "Cooling"},
        {"3": None},
        {"3": ["Heat"]},
        {"162": "true"},
        {"162": 1},
        {"170": True},
        {"170": 101},
        {"170": -1},
        {"170": "82"},
        {"170": float("nan")},
    ],
)
def test_decode_pushed_dps_leaves_out_what_the_schema_does_not_know(dps: dict[str, object]) -> None:
    assert decode_pushed_dps(dps) == {}


def _idle_head() -> DanfossDevice:
    return replace(_head_with_node(), state="NoHeat", valve_opening=1.0, heat_request=False)


def test_pushed_heating_wins_over_a_late_poll_then_expires(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [1000.0]
    monkeypatch.setattr("time.monotonic", lambda: clock[0])
    transport = _RecordingTransport()
    daemon = StandaloneDanfoss2MqttDaemon(transport)
    daemon.publish_fleet([_idle_head()])
    assert _last_state(transport, "Office")["running_state"] == "idle"

    # The head starts heating: published at once, without waiting for the poll.
    daemon.on_cloud_frame(
        "gw", _Frame({"cid": "abcd", "dps": {"3": "Heat", "162": True, "170": 82}})
    )
    state = _last_state(transport, "Office")
    assert (state["running_state"], state["pi_heating_demand"]) == ("heat", 82.0)
    assert state["heat_required"] is True

    # The list still returns the previous values: they do not overwrite the push.
    clock[0] += PUSHED_DP_TTL_S
    daemon.publish_fleet([_idle_head()])
    assert _last_state(transport, "Office")["running_state"] == "heat"

    # Past the delay the list wins again: a lost push cannot freeze the head.
    clock[0] += 1
    daemon.publish_fleet([_idle_head()])
    state = _last_state(transport, "Office")
    assert (state["running_state"], state["pi_heating_demand"]) == ("idle", 1.0)
    assert state["heat_required"] is False


def test_pushed_heating_dps_expire_one_by_one() -> None:
    overlay = HeadOverlay()
    overlay.merge_pushed({"state": "Heat", "valve_opening": 82.0}, now=0.0)
    overlay.merge_pushed({"valve_opening": 60.0}, now=600.0)
    overlay.expire_pushed(now=PUSHED_DP_TTL_S + 1)
    dev = overlay.apply_to(_idle_head())
    assert (dev.state, dev.valve_opening) == ("NoHeat", 60.0)


def test_an_expired_push_does_not_come_back_with_the_next_one(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [1000.0]
    monkeypatch.setattr("time.monotonic", lambda: clock[0])
    transport = _RecordingTransport()
    daemon = StandaloneDanfoss2MqttDaemon(transport)
    daemon.publish_fleet([_idle_head()])
    daemon.apply_cloud_push("abcd", {"3": "Heat", "162": True, "170": 82})
    # A push between two polls keeps the last known values: nothing newer was read.
    clock[0] += PUSHED_DP_TTL_S + 60
    daemon.apply_cloud_push("abcd", {"170": 5})
    state = _last_state(transport, "Office")
    assert (state["running_state"], state["pi_heating_demand"]) == ("heat", 5.0)
    # The next poll replaces what is too old, and a later push does not bring it back.
    daemon.publish_fleet([_idle_head()])
    daemon.apply_cloud_push("abcd", {"170": 4})
    state = _last_state(transport, "Office")
    assert (state["running_state"], state["pi_heating_demand"]) == ("idle", 4.0)
    assert state["heat_required"] is False


def test_pushes_during_the_fleet_publish_are_neither_lost_nor_fatal() -> None:
    """The push arrives on the MQTT thread while the poll publishes from the event loop."""
    transport = _RecordingTransport()
    daemon = StandaloneDanfoss2MqttDaemon(transport)
    daemon.publish_fleet([_idle_head()])
    lost: list[int] = []
    errors: list[BaseException] = []

    def push() -> None:
        try:
            for i in range(300):
                daemon._cloud_overlay.clear()  # each push then adds its fields for the first time
                if daemon.apply_cloud_push("abcd", {"3": "Heat", "170": i % 100}) is None:
                    lost.append(i)
        except BaseException as err:  # noqa: BLE001 - reported by the assert below
            errors.append(err)

    interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:
        thread = threading.Thread(target=push)
        thread.start()
        while thread.is_alive():
            daemon.publish_fleet([_idle_head()])
        thread.join()
    finally:
        sys.setswitchinterval(interval)
    assert (errors, lost) == ([], [])


def test_one_report_with_a_frame_and_a_heating_dp_is_published_once() -> None:
    transport = _RecordingTransport()
    daemon = StandaloneDanfoss2MqttDaemon(transport)
    daemon.publish_fleet([_idle_head()])
    before = len([t for t, _, _ in transport.published if t == "danfoss2mqtt/Office"])
    frame = b64(read_response_frame([(0x0012, 0, 0x29, 2250)]))
    daemon.apply_cloud_push("abcd", {"199": frame, "170": 40})
    state = _last_state(transport, "Office")
    assert (state["occupied_heating_setpoint"], state["pi_heating_demand"]) == (22.5, 40.0)
    after = len([t for t, _, _ in transport.published if t == "danfoss2mqtt/Office"])
    assert after == before + 1


def test_heating_dps_are_ignored_for_a_device_that_is_not_a_head() -> None:
    transport = _RecordingTransport()
    daemon = StandaloneDanfoss2MqttDaemon(transport)
    sensor = DanfossDevice(id="s1", name="Probe", category="sensor", node_id="beef", online=True)
    daemon.publish_fleet([sensor])
    before = len(transport.published)
    assert daemon.apply_cloud_push("beef", {"3": "Heat", "170": 5}) is None
    assert len(transport.published) == before
