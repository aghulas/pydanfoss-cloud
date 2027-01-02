# Zigbee2MQTT Parity & `danfoss-room-coordinator` Stages

How `danfoss-room-coordinator` (in `pydanfoss-cloud` / `danfoss2mqtt`) reproduces Danfoss gateway
and cloud functions for heads paired directly to a Zigbee2MQTT coordinator.

## 1. Functions Provided Above the Head

A standalone Ally head (`014G2461`) on Zigbee2MQTT regulates, runs its internal ZCL weekly
schedule, detects open windows, and exercises its valve. Functions involving multiple devices or
calendars are handled by `danfoss-room-coordinator`:

- **Room = fan-out**: Z2M does not support group writes for sleeping TRVs; the coordinator fans
  out per-head `/set` commands and verifies each head's state topic.
- **Setpoints**: user changes write `occupied_heating_setpoint`; coordinator-driven changes write
  `occupied_heating_setpoint_scheduled`.
- **Room sensor (`014G2480`)**: feeds `external_measured_room_sensor` (resets to `-8000` after 35
  min if `radiator_covered` is true, or 3 h if false).
- **Load balancing**: computes `load_room_mean` across valid heads (`>= 2` estimates, `< 90 min`
  old) and coalesces it with the sensor feed.
- **Schedules & modes**: 7-day ZCL `weekly_schedule` (or per-day `schedule_<day>` on Z2M 2.14.4+),
  R1 ≤ 6 transitions/day validation, and `programming_operation_mode` (`schedule`,
  `schedule_with_preheat`, `setpoint`, `eco`).
- **Holidays & holds**: calendar-edge holiday setpoints (`holiday-transitions.md`) and timed room
  holds (`room-hold.md`).
- **Boiler relays (`014G2479`)**: shadow mode (`relay-shadow.md`) and guarded relay drive
  (`relay-zigbee2mqtt.md`).

## 2. Rollout Stages (all write stages closed by default)

| Stage | Scope | Gate / Option |
|---|---|---|
| **Stage 1** | Virtual rooms, state aggregation, drift reporting, heat demand (read-only) | Always active |
| **Stage 2** | Setpoint fan-out with per-head verification & retry | `armed_rooms` (empty by default) |
| **Stage 3** | Event-driven `014G2480` → `external_measured_room_sensor` feed | `feed_external_sensor` |
| **Stage 4** | Weekly schedule fan-out, R3 comfort/setback rewrite, mode switching | `armed_rooms` (keep `mode_change_keeps_schedule` off: it is not a gate, it skips the 7-day rewrite on return to schedule) |
| **Stage 5** | Room-wide settings fan-out (`room/set-settings`) & hourly drift reconciliation (max 3 tries) | `armed_rooms` for `room/set-settings`; plus `reconcile_drift` for the reconciliation |
| **Stage 6** | Multi-head `load_room_mean` balancing | `feed_load_mean` |
| **Stage 7** | Holiday calendar automation, timed holds, cross-room `window_open_external` | `enable_holidays`, `enable_holds`, `propagate_window_open` |
