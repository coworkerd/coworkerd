# Allocating 4 MiB stream on released 0.6.0

The actual ARM64 `v0.6.0` release reproduces the failure class at both c8 and c32. Both windows are invalid; no throughput or latency result is accepted. This establishes that the observed problem also exists in 0.6.0, but does not establish whether the limit caught live data or collectible garbage.

| Clients | Warmup failures | Timed failures |
| --- | ---: | ---: |
| 8 | 16 | 80 |
| 32 | 0 | 32 |

Examples include aborted response bodies and HTTP 503 replies. Both retained window logs contain `MEMORY_LIMIT_EXCEEDED` and exceptions after a partial response. Log occurrences are not treated as distinct requests or failure counts; the counts above come from the client. The server endpoints and route checks completed before loading.

## Exact inputs

- Product release `v0.6.0`, source `e949e6422e45c464ef2d678a717e7937541265fa`.
- Released package SHA-256 `cb19c04a68d18869a9c54d0e69a4538a3247908064cea8613c783212a5783647`; released image archive `5f83b3ea73c7d1f4c86b1aff3c7f86cddf9352caf9bb57cc8bd5335d1627b62d`.
- Released node `3ebfbca494be3f82a8d6f8af202cf8cde42e8272c88b36ef17e1f23a4aa9cb60`; released child `720dfdbe46c2ee99a5f7595b52a4bf134bf43d0f7bd71afe052fbf76b38160dd`.
- Every package checksum and all four image server binary checksums match the published metadata. The unchanged released image is used directly, without rebuilding or substituting executables. Docker's loaded ID differs from the saved configuration digest; archived configuration and loaded image config/rootfs are exactly equal. The initial inspection by config digest failed before any load and is retained.
- Same original fixture: allocate a fresh 64 KiB Uint8Array filled with 97 on each pull, 64 chunks per 4 MiB response. Source SHA-256 `875098821f9db1b1425a3ac15534806082c82501a1dffbd1881ccd923e6a9f7a`.
- Same original driver/deployment CLI as the completed pre-switch test; no application fixture changes. Fresh cluster; c8 then c32; two-second warmup and six-second timed phase; local owner; six CPU quota on CPUs 0–5; node memory 4 GiB. Endpoint state confirms Worker memory limit **128 MiB** and CPU limit **30,000 ms**, equal to the retained pre-switch run. Full effective state snapshots are included.
- Shared exclusive window: 2026-12-04 10:35:36.479–10:36:30.394 +08:00. Exit 1 preserves the actual failures; runner lock released. No retry of a failed workload window.

The prior `683f1a20` / `abdcb258` pre-switch failure is already recorded on issue #317 and was not repeated. The release result is submitted for the maintainer's version/milestone decision before the next memory-accounting investigation. Endpoint memory snapshots here are not snapshots at the limit and cannot answer the live-versus-garbage question.

Full input hashes, raw client windows, effective states, server logs and release metadata are included. Local paths are redacted as `LOCAL_ROOT/`. `summary.json` correctly has no accepted cells. To recompute that invalid classification, decompress `windows.jsonl.gz` and run `python3 summarize.py .`.
