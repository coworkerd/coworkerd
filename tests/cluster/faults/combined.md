# Two tenants after a cold D1 restart

Use a fresh cluster test project and its disposable bucket. Build the
daemons and install CLI dependencies as for the other cluster tests.
Build the native key reader from the same revision. The default suite
runs this case. To run it by name, use the matching kernel directory.

```sh
cmake --build build --target coworkerd-data-ox-keys
export COWORKERD_CLUSTER_BIN_DIR="$PWD/build"
node --test tests/cluster/faults/combined-preview.test.mjs
node tests/cluster/run.mjs "$kernel" combined-preview
```

The probe uses one node. Two tenants use their own credentials to
create databases and tables with the same names and store different
values at row ID 1. Each write must succeed and return the expected row before
stopping the node. Reuse its original directory and check for a new
member epoch and a cold catalog before reading either tenant.

For each registered namespace the relay observes the conditional term
start, owner locator and conditional first file. Check that the term
precedes the locator and both precede the first file. A file can reach
the bucket on either side of the stop. The native reader parses the keys
and checks the eight-digit term. The independent reader checks
the LTX file and page checksums and replays the pages.
Compute the image digest in page order and derive
the expected D1 bookmark and timestamp before consulting the API.

The first SQL read for each tenant must return exactly its own row.
Each public preview must match its own replayed file, and the two
images must differ. Keep the OX and TX inputs, joint revision, kernel
build and relay positions with the result.
