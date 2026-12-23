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
