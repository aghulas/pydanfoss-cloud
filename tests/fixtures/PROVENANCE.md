# Frozen copy of the regulation-descriptor reference schema

`regulation-descriptor.schema.json` is a **byte-for-byte frozen copy** of the reference format's
JSON Schema, used only by `tests/test_descriptor.py` to validate the descriptor this bridge builds.
It is reference material, not shipped with the package.

- Source repository: `weishaupt2mqtt` (the first bridge to carry the format).
- Source path: `docs/regulation-descriptor.schema.json`.
- Commit: `0cb5d45` (`main`, "Regulation descriptor: JSON Pointers, write state, setpoint in force", #2).
- Format version: `schema: 1`.
- SHA-256: `4ce9ffc6d3798b3118f4b8b6de71e7cdcb4747c357ef991f3b3a0f063f5c35f6`.

The test asserts this SHA-256 so the copy cannot drift silently. The companion spec text lives in
`weishaupt2mqtt/docs/regulation-descriptor.md` at the same commit. No download happens at test time.
