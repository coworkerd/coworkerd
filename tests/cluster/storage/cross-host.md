# RustFS cross-host storage probe

This probe exercises the object-store part of [#318](https://github.com/coworkerd/coworkerd/issues/318).
It places four RustFS 1.0.7 members across three separate Linux test hosts in a 2/1/1 layout.
Each member uses its own Docker volume. Ordinary S3 writes are sent through each of the four
gateways. The product-side workload requires a separate three-node Coworkerd run.

Use dedicated test hosts with Docker access, noninteractive SSH and sudo, Python 3, and iptables.
Before running, pull the pinned RustFS image on each host. The controller needs Python 3 and Node
22 or later. SSH host keys must already be known. The test creates a bridge on each host and
forwards only its own ports over SSH. The test subnet has to be free on each host. The temporary
iptables rules match traffic from the RustFS member containers to the test bridges' RustFS relays.
Coworkerd can still reach an isolated gateway during a storage-member partition.

Use `--member-restart-runs 3` for a standalone repeat of the member restart case on
the same topology. Each round uses distinct object keys. The runner records a failed
first read and gives unavailable keys one more read-back after recovery.

Use `--member-disk-full` with or without `--product-image` to test a full member
volume. The runner mounts a dedicated 256 MiB tmpfs on member 4, confirms the size
and filesystem type, fills that mount, and verifies zero free blocks. It removes the
filler before checking recovery. The other three members use normal test volumes.
The product case configures its control plane to use member 1 while member 4 is full.

```sh
docker pull rustfs/rustfs:1.0.7@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c
python3 tests/cluster/storage/cross-host-storage.py HOST_A HOST_B HOST_C > storage-trial.log
```

Run the partition with its writers confined first to the minority and then to the majority:

```sh
python3 tests/cluster/storage/cross-host-storage.py --partition-sides HOST_A HOST_B HOST_C > partition-trial.log
```

To run the Coworkerd workload, preload the same amd64 Coworkerd image on all three hosts. Keep the
source commit, image ID and build receipt with the output. Install the CLI dependencies and run:

```sh
npm ci --prefix cli
python3 tests/cluster/storage/cross-host-storage.py --product-image IMAGE HOST_A HOST_B HOST_C > product-trial.log
```

The product run uses the three node policies and distinct identities from the installation guide.
It deploys a Durable Object that writes one key per successful request, checks those keys from
each ingress after faults, starts a deployment during each fault, and samples shard holders and
tenant-index revisions from all three nodes after recovery. The byte-level revision probe lists
manifest, tenant-index and shard epoch keys through all four storage gateways, then compares
the bodies of those revisions.

Add `--product-takeover-only` to start with a healthy product and then drain the current
Coworkerd owner while one storage member is paused. The check looks for a higher ownership
epoch on another node and tries a write before resuming the storage member.

Add `--product-partition-only` to run only the product baseline and the storage-member partition.
The control-plane container probes its configured gateway during the cut and records the
gateway's HTTP status to distinguish a reachable degraded gateway from a broken client path.

The controller records UTC epoch milliseconds when the fault starts, becomes active, and begins
healing. Each round includes the time the client dispatched the writes and received their results.
Count rounds that overlap the active fault window separately from writes before and after the
window. Zero winners can occur during an outage. Any round with two successful responses needs
investigation. The controller reads every acknowledged body through each gateway after healing
and again after subsequent faults. It also reads keys from rounds with no success
response. The logged attempt digests distinguish an unchanged key from an applied
write whose acknowledgement was lost. Read-back compares all four gateways.

The recovery records include each gateway's readiness timestamp and reported read, write and
lock quorum. A read-back can include the S3 error code, error cause and request ID when RustFS
provides them. The product run records the control-plane method and route category for each
deploy request, alongside the API error and storage operation if the response identifies it.
These records distinguish the pre-deploy lookup from the version upload and activation request.
After healing, the product runner reads the active version and version list. It
resubmits a failed deployment once only when both match the state before the fault.
It checks that exactly one new version is registered and served through all three
ingresses, and reads back the acknowledged Durable Object keys and revision objects.
The product runner also checks each ingress for a Durable Object key whose write
returned an error or no response.

The log uses synthetic keys, status codes and payload hashes. Credentials are generated for the
test, passed over SSH, and kept in temporary files removed during teardown. Run the storage
trial independently from other tests that use its ports. Retain the raw JSON rows from the run
alongside the matrix of results.
