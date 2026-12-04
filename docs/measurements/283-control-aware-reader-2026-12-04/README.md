# Control-aware reader with the complete clock fix

Candidate kernel `119a31de0d1b964fc09e3039780613a5bfd54da9` is based on clock/durable head `0b9168328bd9c53188db47ae67a9c31ee020d718`. Candidate child SHA-256 `a0a1cec8be5b00909e872d9e078176d80b0128cf810db49a4cd32d9631a2841c`; baseline child `f1f2e5bb928e05d69b258b5da32ce8cfcfde9f9935d3c729ace68b4b492773c4`. Both rate sides use the same product native source `1e4192a4` and node binary `64c60722`; full hashes and helper provenance are in each inputs.json.

The candidate passed all 39 kernel targets, the original SQL regression, normal profiles with generated hash-bound syscall tables and stock observe/enforce, and the full default **101/101** Linux ARM64 cluster suite. The full suite uses product fixture `db5d6045` (native source unchanged from `1e4192a4`), with at most four CPUs per node. Elapsed setup/cleanup included: 4961.2 seconds; window 07:17:38–08:40:19 +08:00 on December 4. No default case was excluded. Quota records and final binary hash verification passed.

| Workload | Concurrency | Baseline req/s | Candidate req/s | Valid windows |
|---|---:|---:|---:|---:|
| Small response | 8 | 4604.20 | 6787.29 | 4 |
| Small response | 32 | 4122.88 | 6822.68 | 4 |
| Small response | 128 | 3814.52 | 6145.84 | 4 |
| 4 MiB stream, reused 64 KiB chunk | 8 | 309.07 | 318.65 | 4 |
| 4 MiB stream, reused 64 KiB chunk | 32 | 348.25 | 352.54 | 4 |

Stream TTFB p99: c8 2.344→1.900 ms; c32 8.913→7.205 ms. Throughput gains here are about 3%/1%, substantially smaller than the old non-control-aware candidate; those old gains are not transferred. The allocating-per-pull fixture remains a separate workload with its earlier failures retained.

The first c128 ABBA has one invalid candidate window: Docker returned `invalid IP:0` during cluster startup, before measured requests. It is retained and excluded. The second complete ABBA is valid. Timed and warm-up replies, no timed reconnects, stable process identities, routing, and named internal-probe dispatch accounting retain the original guards. Diagnostic tracing was not added to these rate windows.

Mechanism decomposition (calls per activation, replies per write, CPU overlap and second-copy start) is still pending. These rates and passing correctness gates do not by themselves prove that mechanism. No reader archive has been requested.
