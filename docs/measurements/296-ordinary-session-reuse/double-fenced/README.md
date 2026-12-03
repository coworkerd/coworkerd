# Repeated FENCED after ordinary owner reselection

This correctness diagnostic uses the existing `COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST=1` node logging on the exact source pairing in `attribution.json`. It is not a performance run. The strengthened fixture performed 611 HTTP 200 and 270 HTTP 503 replies in its first round; owner CPU peaks were 990/993 with overlapping active copies.

The complete selected native event stream contains 270 invocation identities with two FENCED receipts and no subsequent prepared receipt. For example, `node-1.1-invocation-236` submitted to process generation 1, owner 1/session 2/sequence 171, received FENCED, then submitted to owner 2/session 3/sequence 128 and received FENCED again. Source-line references address the retained full node log. This directly establishes repeated refusal after reselection; the node trace alone does not distinguish the kernel's rebalance branch from its other FENCED conditions.

The three-run diagnostic batch also retained two deployment timeouts (runs 1 and 3), with no native workload events. They are not counted as product-path failures or passes. Earlier untraced strengthened-fixture stability runs 7 and 8 also failed with FENCED HTTP 503 while growth and overlap were satisfied. The original lighter fixture's 30 passes do not override these failures.

To recompute the repeated-receipt count, decompress `native-events.jsonl.gz`, group by `invocationId`, and count identities having at least two `phase=fenced` events. Confirm none of those groups has `phase=prepared`. The full-stream hash and binary/source pairing are retained in the attribution file and earlier evidence.
