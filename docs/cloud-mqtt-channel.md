# Tuya Cloud MQTT Channel (Protocol 2.3)

Specification of the Danfoss Ally mobile app's MQTT channel (`m1.tuya<region>.com:8883`), used
by `danfoss2mqtt` (`cloud_mqtt_listen` / `head_settings_writes`) and `danfoss-ally-mcp`.

## 1. Session & Topics

Credentials (`clientId`, `username`, `password`) are derived from the active Path 1a HTTP session
(`sid`, `ecode`, `uid`, `partnerIdentity`) and `install_material` (`mqtt_publish.py`). One
connection is allowed per session (`deviceId`), with TLS on port 8883, MQTT 3.1.1, QoS 1,
keep-alive 60 s.

| Topic | Direction | Purpose |
|---|---|---|
| `smart/mb/in/<gateway-id>` | Gateway → Client | Sub-device DP reports (`protocol: 4`) and write echoes |
| `smart/mb/out/<gateway-id>` | Client → Gateway | Encrypted DP publish (`protocol: 5`) to a sub-device |

## 2. Frame Format (2.3)

```text
header (12 B) = "2.3" | seq (uint32 BE) | origin (uint32 BE) | 0x00
body          = nonce (12 B) | AES-128-GCM ciphertext | tag (16 B)
key           = gateway localKey (16 ASCII chars)
AAD           = header
plaintext     = {"data": {"cid": "<node-id>", "ctype": 0, "dps": {...}}, "protocol": 5, "t": <epoch>}
```

## 3. Validated Capabilities

### Inbound Push-Read Overlay (`cloud_mqtt_listen`)

- Subscribes to `smart/mb/in/<gateway-id>` for all gateways.
- Decodes pushed DPs in real time: temperature, setpoint, mode, heating state, heat demand, valve
  opening, room sensor readings, and DP 199 local tunnel frames.
- Pushed values override the lagged HTTP device list for **15 minutes**, after which polling
  reconciles any discrepancy.

### Guarded DP Writes on Isolated Heads (`head_settings_writes`)

Isolated heads ignore HTTP `settings.change`. Cloud MQTT writes the DP directly and confirms via
the gateway's echo on `smart/mb/in/<gateway-id>` (or cloud re-read):

| DP | Setting | Status |
|---|---|---|
| `30` | Child lock | Proven (2026-11-19) |
| `116` | Open-window detection | Proven (2026-11-19) |
| `18`, `27` | Upper / lower setpoint bounds | Proven (2026-11-19) |
| `120` | Pause setpoint | Proven (2026-11-19) |
| `118` (+ `16`), `119` | Comfort & setback setpoints | Proven (2026-11-19/20) |
| `133`, `101`, `1` | Orientation, viewing direction, preheat | Closed candidates (trial only) |

## 4. Safety & Backoff

- Reconnection backs off exponentially (`5 s` → `5 min`) and rebuilds credentials from the current
  HTTP session.
- Five consecutive broker refusals stop the link until reload.
- No credentials, `clientId`, or device identifiers are logged.
