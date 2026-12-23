# Paired hostname measurement for #1031

Use a clean Linux arm64 checkout of ec169a7123b10268f4bebda63dc8e9640751b687
with its Release binaries under build/, source metadata as in scripts/release.sh,
matching kernel, CLI dependencies, Node 22, Podman and the Compose plugin.
Use log-kinds.py and its known-kinds.json from af734797. Obtain the store
sampler from the U5 measurement at ab9974fb. No product or CI changes.

```sh
git show ab9974fb:tests/cluster/u5-rollback/store-rate.mjs > "$dir/store-rate.mjs"
node --test tests/cluster/hostname-measure/probe.test.mjs
node tests/cluster/hostname-measure/run.mjs "$kernel" "$tool" "$dir/store-rate.mjs" "$dir/new-cell" 5 5
```

The last arguments are the added delay in milliseconds per storage request
(5 or 30) and number of distinct files (5 or 150). Give each of the four
combinations its own new directory and time slot. One local node and one
SeaweedFS instance start fresh per cell. Both node and API storage clients go
through the delay relay. It preserves signed requests and measures the added
wait separately from the storage and network response. Initialization uses
the regular fixture. In the 30 ms / 150-file cell only, deployment at 30 ms
failed with TRIAL_UNAVAILABLE. This driver uses 5 ms for setup of that cell
and switches to 30 ms before installing the two routes. It checks every
request in the timed window against the target delay. The tenant has one entry module plus 4 or 149 distinct
static assets, checked by LIST, and two routes to the same Worker.

After warming the two routes and measuring a quiet interval, send a pair of
GETs on each 50 ms deadline for five minutes. Only Host differs. There is no
retry or wait for the prior responses. Inspect the actual first and last sends,
maximum scheduling lag, status codes, response bodies and counts of 503 by
second of send, starting at second 0. The trace retains only the result of
checking the success body and the structured error fields. A delayed 200 and
a transport error both remain separate from 503.

Before removing the project, collect the timestamped node and API logs and
run #1068 on the node, recording its single normal stop. Check the whole-store
sample intervals, quiet rate, CPU settings, peak rate, held shards, module GET
counts and any transport failures. A capture failure leaves the project for
inspection. The script never manages a virtual machine.

## First deployment and retries for #1082

Use the same CLI and fixtures. The optional release directory is the unpacked
`coworkerd-0.7.2-linux-arm64` package. Verify its archive against the release
checksums and run `sha256sum -c SHA256SUMS` inside it first. The driver uses
the release Dockerfile and entrypoint with its six shipped files in both
services and checks their hashes in each running container. Omitting that
argument selects the checkout build and the matching kernel as above.

```sh
runner=tests/cluster/hostname-measure
node --test "$runner"/*.test.mjs
run_measurement() {
  node "$runner/run.mjs" "$kernel" "$tool" "$dir/store-rate.mjs" "$@"
}
run_measurement "$dir/final-30-150" 30 150 trial
run_measurement "$dir/release-30-150" 30 150 trial "$release_dir"
run_measurement "$dir/final-15-150" 15 150 trial
run_measurement "$dir/final-30-50" 30 50 trial
run_measurement "$dir/final-tool" 30 150 tool
run_measurement "$dir/release-hostname" 30 150 hostname "$release_dir"
```

Each trial cell keeps one delay for both clients from startup. The first
two cells make three submissions of alfa/probe@v1 on the same node, tenant
and store. The other trial cells each make a single submission. Each
submission follows a 30 s interval without client traffic for measuring the
store. Compare the API PUTs with the new recentTrials entries and definition
hashes. A successful idempotent response need not run another trial.
Relay records use opaque sequential numbers to distinguish module keys.
Count node GETs started during each trial, with upstream response headers
observed by the deadline and overall. A relay response alone cannot prove
that the node consumed the bytes. Check the final active version, read back
successful deployments and count distinct module keys in the store.

The hostname cell retains the original 5 ms deployment and switch to 30 ms
before installing routes. It does not run the three trial submissions.

The separate tool cell performs one operator deployment on a fresh final
fixture. It uses the same adapter input and compares the resulting node
definition hash with the ordinary attempts. The Compose tool points to the
same 30 ms relay as the API. It uses `upsert --trial-timeout-ms 15000` with
zero retries. This setting belongs to the internal tool with direct store
access. Ordinary tenant deployment via the API has no such option.
