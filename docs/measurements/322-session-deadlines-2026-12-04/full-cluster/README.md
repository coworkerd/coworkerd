# Full final-head cluster gate

Accepted kernel `0b9168328bd9c53188db47ae67a9c31ee020d718`; current product fixture `db5d6045f8069f35571baf2611977ed27b64d2c1`. Native product binaries were built from `1e4192a4a6adf4faaa4d86cd3afb5f6de197c701`; the current tree changes only CI, documentation, and the added frozen-peer fixture relative to that native source. Exact hashes are in inputs.json and were checked again after the run.

The complete default suite executed **101 unique cases, 0 failed**, on Linux ARM64 with each node limited to at most four CPUs; runtime cgroup assertions and quota records are included. No default case was excluded. Elapsed including setup and cleanup: 4954.8 seconds. The window ran 2026-12-04 05:09:59–06:32:34 +08:00 and released its lock with exit 0.

The preceding normal profile run generated hash-bound startup/steady tables (62/55 calls) for this child and both stock observe/enforce cases passed. The original SQL deadline case is included in the complete suite. This is the clock/durable combined head, without the reader performance change. Archive dispatch/publication remains maintainer-owned.
