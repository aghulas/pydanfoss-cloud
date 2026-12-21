// DRAFT — NOT INSTALLED. Zigbee2MQTT external converter for the Danfoss Ally boiler relay 014G2479.
//
// Use it ONLY if the interview on real hardware shows that the relay has no usable `genOnOff`
// (0x0006) cluster and talks through the Tuya cluster `manuSpecificTuya` (0xEF00), its single
// cloud data point being DP 1 = on/off (`interface-contract.md` §4.6 in ha-danfoss-ally; design
// `relay-zigbee.md` §2.2, risk "Tuya 0xEF00"). If the interview shows `genOnOff`, Zigbee2MQTT's
// automatically generated definition already exposes `state`, and this file is NOT needed.
//
// Before any use:
//   1. Replace the fingerprint below with the `model_id` and `manufacturer` the interview reported
//      (Zigbee2MQTT device page, "About"). They are NOT known today: the values below are
//      placeholders that match no device, on purpose.
//   2. Rémi decides to install it (copy into Zigbee2MQTT's data folder `external_converters/`,
//      restart Zigbee2MQTT, re-interview the relay). Installing it is a change to the live
//      Zigbee2MQTT, outside this package.
//   3. The coordinator then reads `state` as usual (`relays_z2m`, `state_key` "state").
//
// Proof levels: the Tuya datapoint helpers are Zigbee2MQTT's own [Z]; DP 1 = on/off is the cloud
// contract [R]; that the relay speaks 0xEF00 at all is a hypothesis [H].

import * as exposes from "zigbee-herdsman-converters/lib/exposes";
import * as tuya from "zigbee-herdsman-converters/lib/tuya";

const e = exposes.presets;

export default {
    // PLACEHOLDERS: fill from the interview (model_id, manufacturer). Matches nothing as is.
    fingerprint: tuya.fingerprint("FILL_MODEL_ID_FROM_INTERVIEW", ["FILL_MANUFACTURER_FROM_INTERVIEW"]),
    model: "014G2479",
    vendor: "Danfoss",
    description: "Ally boiler relay (external converter draft, Tuya 0xEF00, DP 1 on/off)",
    fromZigbee: [tuya.fz.datapoints],
    toZigbee: [tuya.tz.datapoints],
    configure: tuya.configureMagicPacket,
    exposes: [e.switch()],
    meta: {
        tuyaDatapoints: [[1, "state", tuya.valueConverter.onOff]],
    },
};
