# Frozen copy of the regulation-descriptor reference schema

`regulation-descriptor.schema.json` is a **byte-for-byte frozen copy** of the reference format's
JSON Schema, used only by `tests/test_descriptor.py` to validate the descriptor this bridge builds.
It is reference material, not shipped with the package.

- Source repository: `weishaupt2mqtt` (the first bridge to carry the format).
- Source path: `docs/regulation-descriptor.schema.json`.
- Branch / commit: `descriptor-whole-installation` @ `84c8fcb`
  ("Regulation descriptor: the fourth round of format decisions", PR aghulas/weishaupt2mqtt#3,
  open, not merged).
- Format version: `schema: 1` (unchanged; no released bridge carries the descriptor yet).
- SHA-256: `85c5965d3786bf2cb3ffa4ae8fb301c27d19fae749ca6830645949ab4e610f26`.

The test asserts this SHA-256 so the copy cannot drift silently. The companion spec text lives in
`weishaupt2mqtt/docs/regulation-descriptor.md` at the same commit. No download happens at test time.

## History

- `0cb5d45` (schema 1, third round): first frozen copy used by this bridge's descriptor.
- `84c8fcb` (schema 1, fourth round, current): `vendor_code` → `vendor_codes` (list of
  `{code, source?}`) and `loop.actuator` → `loop.actuators` (list of `{role, parameter, field?}`)
  are both refused by the schema (`not: {}`); a loop/watch point may be a `{parameter, field}`
  pair; `unit` may be `null` (unknown); `same_as` / `shared_with` / `no_fault_value` /
  `heat_generator` added.
