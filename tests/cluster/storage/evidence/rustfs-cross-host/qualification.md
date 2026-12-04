# RustFS 1.0.7 distributed qualification decision

[Issue #318](https://github.com/coworkerd/coworkerd/issues/318) asked for the evidence
needed to decide support. The tested four-member, three-host topology has a failed
first post-readiness read-back, so the evidence does not qualify distributed RustFS
1.0.7. This is a result for the recorded configuration and build. The 0.6.1 guide's
single-host evidence is recorded separately.

## What the failed gate establishes

The failure was HTTP 503 from gateway 1 when it first read a conditional replacement
that gateway 1 had acknowledged. Gateway 4 had just restarted. The other three
gateways returned the winning bytes and gateway 1 returned them in later checks.
Thus the read-back gate failed on availability. No observed successful response
contained another body, and the acknowledged replacement was still readable.

The old response lacked a request ID, error code and cause. Two instrumented
full-matrix repeats and three focused member-restart cycles did not reproduce it.
Their 1,380 successful reads after healing strengthen the recovery evidence and
leave the original failed gate in the record. See the [diagnosis and receipts](diagnosis.md).

## What the evidence covers

All test kernels, RustFS and product versions, fault sequences, conditional writers
and observations are recorded in the [fault matrix](README.md) and the linked JSONL.
The product checks apply to observed keys, revisions and ownership snapshots. The
deliberate owner drain test covered a storage member pause. Ownership changes
during the other failures were not forced.

The independent disk-capacity test verified a full member volume and recovery.
The deployment recovery run confirmed the previous version was still active after
each failed submission, then confirmed that one state-checked resubmission served
one new version through all three ingresses. This establishes recovery for the
observed version submissions and preserves the availability failures during the
faults. Neither check reverses the standalone post-readiness read-back failure.

The upstream issues identified in the accepted [assessment](https://github.com/coworkerd/coworkerd/issues/190#issuecomment-7386857782)
were assessed using upstream source, release and report evidence. The tests here
exercise ordinary storage faults and the product contract. They do not establish
whether each reported upstream defect is fixed. RustFS 1.0.7 remains the latest
stable release checked for this decision. [Upstream releases](https://github.com/rustfs/rustfs/releases)

A future qualification should record a candidate containing the relevant upstream
changes and repeat the same record-based gates, including the first acknowledged
object read through every gateway after recovery. Keep the deployment recovery and
cross-host ownership checks as explicit properties.
