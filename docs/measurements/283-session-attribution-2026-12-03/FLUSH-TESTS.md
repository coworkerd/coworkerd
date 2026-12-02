# Child flush scheduling: correctness qualification, not throughput

Team cow-b. These are isolated evidence patches on kernel `a191065a2ea566437010612732a1acac3e59219b`, with Cap'n Proto pinned to its existing `4eefccbcf5ea704981a509005ce4f991cf93054f`. No production change or throughput recovery is claimed. **Neither scheduling candidate has run ABBA. Neither has passed the original complete directed test set.**

The requested plain behavior remains to be verified: queued replies must leave before the next message is read. Replacing `evalLast` with `evalLater` or `evalNow` does not by itself prove that ordering, because the preceding write continuation remains asynchronous. No bounded variant has been built.

## Paired builds and unchanged original tests

All three use the same Release build command/toolchain and shared cache, with no stage/wire instrumentation. The dependency generator adds a patch while preserving the dependency commit/archive hash. Source snapshots, generated lock-file differences, commands, phase outputs and full test logs are published under `raw/flush-*` and `tools/flush`. The candidates are retained as patches rather than passing source commits.

| Child variant | SHA-256 | Original RPC suite | Original two-party suite |
|---|---|---|---|
| Unmodified local control | `e1a399040f7910fc357e3111cf703964db2b4006ba6728a321acdd61b835ede7` | pass | 19/19 pass |
| `evalLast` → `evalLater` | `4ad5f5a33f30214cd4908a19c3422b8cfb0baa5fa5ee586b0e880093de62f471` | pass | 18 pass, 1 fail |
| `evalLast` → `evalNow` | `f83fa83d36f100067daa7d9a4bf65a92423b675afc9efa3078255042f5e411b4` | pass | 18 pass, 1 fail |

Both failures are the unchanged test **Streaming over RPC then unwrap with CapabilitySet**, with `Nothing to wait for; this thread would hang forever`. Test-only INFO markers, with all original assertions and waits retained, locate the evalLater failure at the send-credit promise wait after one server completion; resolving the capability itself succeeds. The initial marker run omitted verbose output and remains preserved separately.

The local control ELF is not byte-identical to the previously used production ELF `4a6c5937...`. Its 20 differing bytes comprise the 16-byte build ID and four instruction bytes (two address-setup instructions differ in order). The byte-difference inventory is retained; this is not a claim of proven semantic equivalence. A future ablation must use the same-command local control and record actual running hashes.

## Independent additional streaming audit

An additional test was inserted into private copies of the exact dependency, identically on control and evalNow sides. **The original failing test remains present and unchanged.** The additional test checks each server value in exact ascending order, one active fulfiller, bounded completion count, no early unwrap, no early completion of the subsequently local call, exact server identity at unwrap and exact final completion count. It permits multiple server completions while waiting for send credit, and explicitly measures how many are needed. Its patch and complete source are in `tools/flush/flush-credit-audit.patch` and `flush-credit-audit-test.c++`.

| Observation | Original scheduling | evalNow scheduling |
|---|---:|---:|
| Calls sent before initial credit block | 483 | 590 |
| Server completions before credit promise resolves | 1 | 4 |
| Exact ordered completions, including final local call | 484 | 591 |
| Additional audit | pass | pass |
| Full augmented two-party target | 20 pass | 19 pass, **1 original failure** |
| Target exit | 0 | 3 |

The collection harness exits 0 after recording both target statuses; that is **not** a declaration that both targets pass. The dedicated phase ended with the resource lock released. These are test counts, not performance measurements.

The source at this dependency pin calculates send readiness from bytes in flight, maximum message size and the stream window (`WindowFlowController::isReady()` in `rpc.c++`). A send promise means readiness to send more, not acknowledgment of delivery. These observations narrow the original failure to a different credit-release boundary under the changed scheduling. They do not establish that the original test is wrong or that every streaming behavior is safe. The original failure is still a qualification limitation.

## Remaining work

Maintainer review of this qualification result precedes treating a candidate as ready for performance measurement. No assertion has been removed, no failed window relabeled, and neither candidate is a production proposal. The requested c8/c32 free-growth ABBA, simultaneous CPU share, socket writes, per-side CPU per reply, actual send-before-next-read order and remaining node-side deferral are **not yet measured** for a flush candidate. The original node and growth/admission gates remain the intended control; child behavior changes first.
