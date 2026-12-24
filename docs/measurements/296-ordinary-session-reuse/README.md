# Ordinary session reuse under CPU-driven growth

## Historical scope

The measurements below are the initial 200,000-iteration fixture and the exact earlier product/kernel pair listed under Source and artifacts. “Final fixture” in those records means the last version of that initial experiment, not the current regression or complete #296 acceptance. The current fixture uses 10 million iterations per call. Stronger testing later exposed a second failure: optional balancing could fence both the initial and the single reselected Open. The matched node/kernel fix marks only the authenticated reselection, preserving identity, drain and resource guards.

See the retained [double-FENCED evidence](https://github.com/coworkerd/coworkerd/tree/f29d2663faef0e4447bddea3a6f08256c37aded9/docs/measurements/296-ordinary-session-reuse/double-fenced), [30 fresh stronger-fixture runs](https://github.com/coworkerd/coworkerd/tree/5e1e446a35d059cba574b0528d44190c6158d19b/docs/measurements/296-ordinary-session-reuse/reselection-stability), and [complete local gate](https://github.com/coworkerd/coworkerd/tree/7e901c63c21895996d31ffcb5742c5fe91027f07/docs/measurements/296-ordinary-session-reuse/full-local-gate) for product `77f0887a3acb7d1f6ee50c2ce29d3374fa00af6b` / kernel `634a6dd5415f891a560d4ed50f83bb1ff1150fa2`.

The published pin is kernel `9f375320addb8a8986d11d97540d25da45d726d7`, which adds only a bounded test wait for registration credit release after lookup EOF. The first archive failure and [test-only correction evidence](https://github.com/coworkerd/coworkerd/tree/034db2976b946495c292d81a2da97235cdb33e0b/docs/measurements/296-ordinary-session-reuse/registration-credit-wait) remain retained; the corrected [archive build](https://github.com/coworkerd/coworkerd/actions/runs/47065558129) passed both architectures. Published-pair product checks are tracked in [PR303](https://github.com/coworkerd/coworkerd/pull/303). Earlier passes do not override later failures or imply throughput acceptance.

## Initial reproduction

The current-product regression fails with the published kernel and passes with the ordinary registration fix. The final fixture uses 32 clients with 200,000 dependent integer iterations per call. One client holds its response for one second while the other 31 sustain CPU load; this makes overlapping calls across an owner transition observable without changing any growth gate. Every response checks HTTP 200, the request ID, computed checksum and node. Each of two rounds must observe overlapping active copies and two owner CPU peaks of at least 700 permille. Between rounds, owners must exit, release descriptors and retain their isolates; both retained copies must serve again.

| Final fixture | Round | HTTP 200 | HTTP 503 | Owner CPU peaks (permille) | Both active |
|---|---:|---:|---:|---|---|
| Published kernel | 0 | 9,893 | 10,324 | 736 / 755 | yes |
| Fixed kernel | 0 | 13,863 | 0 | 716 / 780 | yes |
| Fixed kernel after idle exit | 1 | 14,011 | 0 | 725 / 761 | yes |

The published-kernel case fails on the response assertion and does not reach its second round. The fixed case exits zero after both rounds and idle/return assertions. This is correctness evidence, not a throughput comparison.

## Source and artifacts

Runtime product: `e3cda7d7a74879e9293cf6a069911b3827d32448` in both arms. The original kernel is `bdebde7dbece225ca3ce81f4e282bc200f48b34c`, archive `10e9dfebb25e70a1ece8e3e327cec529ac107da5a79a3e3bb054df304e05fac6`. The fixed kernel is the `db6c38eb3` source commit. The regression is in `tests/cluster/stateless-cpu-growth.mjs`, registered as `stateless-cpu-growth` in the normal cluster runner.

- Node in both arms: `c782bdb5ad65ce5261275c3ca6df61b38b0ea4a396b58be11747868d8401fb8c`.
- Original threaded child: `edbc5613ef9844478f8b55adc396794362986488cbbaa4d88dd341be43b3f5c9`.
- Fixed threaded child: `2de8ffeaef0ce7274847e1cf779a676706f36517a0f92b2959732beec2f61842`.
- The ordinary `workerd`, API server and launcher are unchanged between arms; all five hashes are in each result. Pre/post checks match.

The final two `.mjs` fixture snapshots are byte-identical. Run [`python3 verify.py`](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/measurements/296-ordinary-session-reuse/verify.py) in this directory in a `v0.7.3` checkout to verify fixture hashes, outcomes and the final guards from the selected records. Each `.json` contains all lifecycle samples emitted by that run, its status totals, assertion outcome and the SHA-256 of the retained full private log. The latter is retained rather than published with unrelated cluster diagnostics. The run source includes the explicit idle/return assertions; successful completion establishes those assertions were executed.

## Cause and coverage

The node requests `reuseRegisteredSession=true` when registering. Ordinary routing discarded that value and queued `false`, so revisiting an owner with an existing peer session returned `U`. The fix propagates the offer. Reuse still waits for publication, confirms the live endpoint, and preserves process generation, owner exclusion and draining checks. The node requires a matching complete endpoint and a live, non-draining cached session. The lookup creates no invocation and releases its temporary first-open credit. The kernel's 127 threaded-server tests pass, including the added ordinary-path lookup and existing refusal/publication/retirement cases; the product native RPC session test also passes.

This establishes the source defect and removes all 503 responses in the final regression. It does not claim that every historical 503 had this cause or that other refusal paths cannot exist. No external process capture is involved.

The older `stateless-copy-growth` case holds one CPU-heavy call, sends one growth probe, waits for quiescence, and makes one wake-up call. It does not sustain concurrent requests that revisit an already registered owner.

## Preserved failed fixture versions

Version 1 used immediate responses. Its fixed-kernel run returned only 200s but failed the simultaneous-active guard. Version 2 waited five milliseconds after every CPU calculation. Its fixed run returned only 200s in both rounds but failed the second round's simultaneous-active guard. These remain failures, with their exact fixture snapshots and records. Version 3 deliberately holds one lane across lifecycle publication and strengthens the CPU guard to require both owners to cross 700. Its original and fixed runs use the same final fixture. No guard was removed to accept an earlier failure.

The #283 reader-boundary experiment is separate. Its rate acceptance must run after this correctness fix is integrated and the matching kernel is pinned.
