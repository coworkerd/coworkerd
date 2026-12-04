# Readiness and deployment failures in the RustFS qualification

Follow-up for [#318](https://github.com/coworkerd/coworkerd/issues/318). The diagnostic
runs retain the three-host topology, RustFS 1.0.7 and the Coworkerd build from
`1e4192a4a6adf4faaa4d86cd3afb5f6de197c701`. The probes retain status, safe error
codes and timing. They do not retain request URLs, credentials or response error bodies.

## Node readiness and object read-back

RustFS 1.0.7's `/health/ready` checks the node's storage read quorum and shared-lock
quorum alongside other readiness dependencies. The check uses storage and peer
observations. It does not read the acknowledged object or acquire that object's lock.
Write quorum is reported separately. The readiness source uses cached lock-quorum
observations with a default one-second TTL. A successful readiness response and an
object GET failing shortly afterward are compatible outcomes.
[RustFS readiness implementation](https://github.com/rustfs/rustfs/blob/1.0.7/rustfs/src/server/readiness.rs) ·
[RustFS health HTTP response](https://github.com/rustfs/rustfs/blob/1.0.7/rustfs/src/server/health.rs) ·
[Cache default](https://github.com/rustfs/rustfs/blob/1.0.7/crates/config/src/constants/health.rs)

The earlier run observed one first-read 503 after readiness. Gateway 1 had acknowledged
the winning replacement for that key and later returned the correct bytes. Gateway 4
was the member that restarted. The other three gateways returned the acknowledged
bytes on the first pass. The retained GET receipt has the HTTP status and response
digest. It lacks the request ID, S3 error code and RustFS cause header. A separate
replacement attempt through gateway 3 returned `ServiceUnavailable` during the fault.
That PUT receipt does not identify the later GET error on gateway 1.
[Original raw repeat](storage-repeat.jsonl)

Two instrumented runs each exercised the healthy control and the four fault phases.
The 524 and 520 post-healing gateway GETs all returned HTTP 200 with the acknowledged
bytes. The probes now retain status, request ID, error code, cause header when available,
and timestamps. The original post-readiness failure did not recur in these runs.
[First instrumented run](storage-readiness-diagnostics.jsonl) ·
[Second instrumented run](storage-readiness-diagnostics-repeat.jsonl)

A focused repeat on the same three hosts restarted member 4 three more times.
Each cycle ran ten conditional-write races on distinct keys. Seventeen races
overlapped the applied fault, and no race had more than one winner. The first
GET in each recovery cycle started 62–67 ms after all four gateways reported ready.
The three cycles returned HTTP 200 with the expected bytes on all 336 post-restart
GETs (72, 112 and 152, including previously acknowledged keys). The original
post-readiness 503 did not recur. A failed read would trigger one additional
read-back of the affected key while preserving the original failure.
[Focused restart receipts](storage-member-restart-focused.jsonl)

## Deployment requests

`cowctl deploy --no-wait` reads the Worker state before sending the version PUT. A failure
on the latter occurs before the CLI's optional convergence wait. The topology gives the
control plane one storage endpoint, gateway 4. The member-restart and partition rows
respectively restart that gateway and isolate it on the one-member side. The pause row
pauses member 3 while gateway 4 remains on the serving side.
[Coworkerd CLI entry point](https://github.com/coworkerd/coworkerd/blob/1e4192a4a6adf4faaa4d86cd3afb5f6de197c701/cli/bin/cowctl.mjs#L402) ·
[Deployment operation order](https://github.com/coworkerd/coworkerd/blob/1e4192a4a6adf4faaa4d86cd3afb5f6de197c701/apiserver/deployment-tool.c%2B%2B#L632)

The original partition rules matched every sender entering the test bridge on the way
to a remote RustFS gateway alias. That included the control-plane container. In the
instrumented run of that layout, the version PUT returned `STORAGE_UNAVAILABLE` from
a storage transport failure. It received no HTTP response from RustFS. That outcome
covers a product-to-storage network cut as well as a member-to-member cut.

The updated rules match traffic from the RustFS member containers only. The product
can still connect to the isolated gateway. The partition-only run probes the gateway
from inside the control-plane container to verify that distinction.

| Fault in the diagnostic repeat | Pre-deploy Worker state GET | Version PUT | Where the PUT stopped |
| --- | ---: | ---: | --- |
| Control plane's RustFS member killed and restarted | 200 | 503 | RustFS returned HTTP 503 on the Worker definition GET |
| Another RustFS member paused and resumed | 200 | 200 | Deployment completed |
| Original partition, including the control-plane path to gateway 4 | 200 | 503 | Storage transport exchange failed |
| All RustFS members restarted | 200 | 503 | RustFS returned HTTP 503 on the Worker definition GET |

The restart failure strings include a `definitions/` key. That error is emitted by
`publishObjects` while it reads the immutable definition, before it runs the trial
load or commits the new tenant manifest. The 503 is the final storage response seen
by the control plane. The receipt does not establish RustFS's internal cause or the
number of wire attempts. The transport failure takes a different path.
[Definition read](https://github.com/coworkerd/coworkerd/blob/1e4192a4a6adf4faaa4d86cd3afb5f6de197c701/apiserver/deployment-tool.c%2B%2B#L322) ·
[Raw control-plane receipts](product-deployment-diagnostics.jsonl)

## Member-only partition repeat

During the corrected 3/1 partition, gateway 4 returned HTTP 503 to a readiness request
issued from the control-plane container. The control plane could therefore reach the
isolated gateway. Worker state GET returned 200. The version PUT returned HTTP 503
with `STORAGE_UNAVAILABLE` after 10.034 seconds, while the partition was still active.
The object-store client had timed out in its `answer` phase while awaiting the HTTP
response. The receipt does not identify which object-store operation was waiting or
why RustFS had not answered yet. The elapsed time is for the version PUT as a whole.
[Response timeout](https://github.com/coworkerd/coworkerd/blob/1e4192a4a6adf4faaa4d86cd3afb5f6de197c701/common/object-store.c%2B%2B#L700)

After healing, all 15 acknowledged Durable Object keys read back through all three
Coworkerd ingresses. One shard holder was observed and all three node snapshots still
showed the baseline tenant-index revision 3. The observed revision-key listings and
bytes matched across all four RustFS gateways. The distributed qualification remains
open with the original read-back failure and the failed deployments in the record.
[Raw member-only partition receipts](product-separated-partition.jsonl)
