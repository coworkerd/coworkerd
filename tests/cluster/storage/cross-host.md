# RustFS cross-host storage probe

This probe exercises the object-store part of [#318](https://github.com/coworkerd/coworkerd/issues/318).
It places four RustFS 1.0.7 members across three separate Linux test hosts in a 2/1/1 layout.
Each member uses its own Docker volume. Ordinary S3 writes are sent through each of the four
gateways. The product-side workload requires a separate three-node Coworkerd run.

Use dedicated test hosts with Docker access, noninteractive SSH and sudo, Python 3, and iptables.
Before running, pull the pinned RustFS image on each host. The controller needs Python 3 and Node
22 or later. SSH host keys must already be known. The test creates a bridge on each host and
forwards only its own ports over SSH. The test subnet has to be free on each host. The temporary
iptables rules only match traffic attempting to reach the test bridges' RustFS relays.

```sh
docker pull rustfs/rustfs:1.0.7@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c
python3 tests/cluster/storage/cross-host-storage.py HOST_A HOST_B HOST_C > storage-trial.log
```

The controller records UTC epoch milliseconds when the fault starts, becomes active, and begins
healing. Each round includes the time the client dispatched the writes and received their results.
Count rounds that overlap the active fault window separately from writes before and after the
window. Zero winners can occur during an outage. Any round with two successful responses needs
investigation. The controller reads every acknowledged body through each gateway after healing
and again after subsequent faults. A read-back row includes whether all four bodies matched.

The log uses synthetic keys, status codes and payload hashes. Credentials are generated for the
test, passed over SSH, and kept in temporary files removed during teardown. Run the storage
trial independently from other tests that use its ports. Retain the raw JSON rows from the run
alongside the matrix of results.
