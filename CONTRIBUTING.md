# Contributing

## Building

- **The daemons for the host** (macOS or Linux, with CMake 3.24 or newer, Ninja, OpenSSL, SQLite 3.31 or newer, Git and a C++23 compiler):
  `bash scripts/build.sh` builds `build/coworkerd` and `build/coworkerd-apiserver`. It fetches Cap'n Proto from GitHub
  and applies the [node's Cap'n Proto patches](patches/README.md) to it. The launcher, `coworkerd-launcher`, is
  Linux only: there `build.sh` builds it too, which takes a C compiler as well.
- **cowctl**: `npm ci --prefix cli` installs its dependencies (Node.js 22.5 or newer: the wrangler and Miniflare it
  pins require Node.js 22, and its adapter uses `path.matchesGlob`); `node cli/bin/cowctl.mjs` runs it.
- **The Linux kernel binaries**: `python3 scripts/fetch-kernel.py` fetches and verifies the matching
  `workerd`, `coworkerd-threaded` and system call allowlist. It prints the installation directory under
  `build/kernel/`. It requires Python 3.9 or newer and uses curl for public GitHub Releases downloads. The checkout pins
  the fork commit and archive SHA-256 values in [kernel/artifacts.json](kernel/artifacts.json). Use `--local-dir DIR`
  for a local release mirror. Fetch verifies the same SHA-256 for a download, a local archive, or a cached archive.
  For an architecture with no published archive, see [Building the kernel from source](#building-the-kernel-from-source).
- **Linux binaries, a release package and its image**: `scripts/release.sh <version>` builds `coworkerd`,
  `coworkerd-apiserver` and `coworkerd-launcher` in a Linux toolchain container
  ([scripts/toolchain/](scripts/toolchain/) has setup instructions), calls the same fetch script, and assembles the
  package and image `ghcr.io/coworkerd/coworkerd:<version>` with the verified binaries and allowlist. Use
  `--kernel-dir DIR` to consume a local release mirror. The toolchain container needs a configured CMake tree, and the
  release version must match `cli/package.json`. Build each product release archive on a machine of its architecture.

### Building the kernel from source

On Linux, install Bazelisk as `bazel`, Git, Python 3 and the libxml2 runtime library (`libxml2.so.2`).
Bazel downloads the compiler, linker and sysroot. The downloaded linker loads libxml2 from the host.

On Linux, run from the repository root to check out and build the pinned fork commit:

```bash
python3 scripts/workerd-source.py checkout
(cd workerd && bazel build --config=release //src/workerd/server:workerd //src/workerd/threaded:coworkerd-threaded)
```

Generate the allowlist on the target architecture using profiles from `scripts/syscall-profile.mjs` and
`scripts/syscall-allowlist.py` as described in the system call allowlist section of the
[installation guide](docs/guide/install.md). Run the generator from a directory where you can pass relative
paths for every `--workerd` and `--profile` input, because it writes those paths into `allowlist.json`.
The profiling binary directory must contain both `workerd` and its sibling `coworkerd-threaded`.
The profiler records their separate hashes and selects the traced program by process role. A legacy GC
counter absent from the threaded lifecycle is recorded as unobserved, not as a successful collection.
The generated allowlist must name the exact `workerd` being packaged; keep the paired threaded hash
in the profile provenance with the archive record.

When running `scripts/syscall-profile.mjs` directly in the profiling container, set
`COWORKERD_PROFILE_BIN_DIR` to the directory containing the profiling binaries. The optional
`COWORKERD_PROFILE_STACK_DIR` sets the disposable stack directory (default `/tmp/coworkerd-lab-stack`),
`COWORKERD_PROFILE_SERVER_LOG` mirrors node output to a file, and `COWORKERD_PROFILE_MACHINE` labels
the machine in the profile record. See the usage in [the script](scripts/syscall-profile.mjs).
If `ALLOWLIST` is the generated directory, package and unpack your build into the same layout as the fetch command:

```bash
case "$(uname -m)" in
  x86_64) arch=linux-x86_64 ;;
  aarch64|arm64) arch=linux-arm64 ;;
esac
python3 scripts/package-kernel.py --arch "$arch" --allowlist "$ALLOWLIST" --out build/kernel-release
mkdir -p build/local-kernel
tar -xzf "build/kernel-release/coworkerd-kernel-$arch.tar.gz" -C build/local-kernel
export KERNEL_DIR="$PWD/build/local-kernel"
```

The executables are siblings, with the three generated files in `allowlist/` and a `kernel.json` build record
alongside them. Use `-DCOWORKERD_TEST_WORKERD="$KERNEL_DIR/workerd"` to test the local build.

### Preparing a product release

After the release gates are accepted, a maintainer dispatches
[Prepare Coworkerd release](https://github.com/coworkerd/coworkerd/actions/workflows/product-release.yml)
from `main` with the version in `cli/package.json`. Before dispatch, confirm the open issues named in
`docs/releases/<version>.md`, and look at the last [`Nightly`](#what-runs-at-night): a red check that concerns the
product stops the release.

A release does not test the source again. The workflow first looks for a full green run of the hosted checks on exactly
this tree, and stops without one. Each Linux runner then builds once with `scripts/release.sh` and the dispatched
commit's kernel pin, checks that the daemons in the package match the build byte for byte, and tries the saved image with
the packaged `cowctl`: the two system call cases and five cluster cases (reads and writes, an owner that is killed, a
restart of one node after the other, a partner that leaves, a store that stops answering). One failure means no draft.
Before you publish the draft, install its package on machines and upgrade a cluster of the last release to it under
writing.

With `verify_only` the workflow creates no draft and may be dispatched from another branch than `main`. It then runs all
unit tests against the packaged threaded executable and the whole cluster suite against the saved images, on both
architectures, in eleven groups each. Cases that require test hooks replace only the node daemon with
`coworkerd-platform-test` in an image derived from the saved image. Use it for a new kernel, for example: the arm64
suite runs nowhere else.

After both architectures pass, the workflow verifies the assets and assembles the multi-arch image index from the two
saved images. It keeps the index's OCI layout as the artifact `image-layout` of the run (90 days), attaches the two
packages, the two records and one `SHA256SUMS` to a draft for the tested commit, and ends the draft's notes with the
index digest. Each record names the index digest (`image.index`) and the run (`image.run`); the saved images are not
release files. Check the draft and its assets before publishing it. If an upload fails after GitHub creates the draft,
inspect the draft before retrying.

Publishing the draft starts [Publish container image](.github/workflows/publish-image.yml). It takes the layout of
the run the records name, checks that its only entry is the index the records name and that every blob hashes to its
digest, and pushes it as it is to `ghcr.io/coworkerd/coworkerd:<version>` (and `latest` for the repository's latest
release). Publish within the 90 days; after that, the release workflow has to run again. Dispatched with a release tag
(a draft too) and without `push`, it runs the same checks and pushes nothing.

## CI and local unit tests

The `CI` workflow runs on pushes to `main` and, for a pull request, when a run is asked for with the `run-ci` label
([Asking for the hosted run](#asking-for-the-hosted-run)), on GitHub-hosted Ubuntu 24.04 x86_64 runners. The required
**`Build and unit tests (linux-x86_64)`** check waits for the Linux build, both parts of the unit and component tests
and every [cluster integration shard](tests/cluster/README.md). The shards start when a build job of their own has
uploaded the daemons; they do not wait for the unit tests. What takes too long for a pull request runs
[every night](#what-runs-at-night).
A pull request that changes only documents (`docs/` and `*.md`, except for `docs/guide/compat.md`,
`docs/bucket-format.md`, `docs/cluster-state.md` and `docs/durable-data-format.md`, which the cluster checks) runs a document check instead of the builds and the cluster, and the
required check passes on that.
A pull request that changes only modules of 0.7 that nothing calls yet (files below `node/data/`, `common/state/`,
`apiserver/state/` and `node/catalog/`, with or without documents) runs the builds and the unit tests and skips the
cluster; the required check passes on the Linux build and unit tests. A cut-over pull request of 0.7 ends this for the
directories it wires in.
A pull request whose base is not `main` is a part of a larger one: it runs the Linux build and the unit tests only
(the document check, when it changes only documents) and reports them as
**`Build and unit tests of a part (linux-x86_64)`**. That name does not satisfy the required check: when the base of
such a pull request is changed to `main`, ask for a new run. The cluster runs for the pull request
of the base branch before it reaches `main`; a base branch with no pull request of its own does not get it.
Build dependencies come from Ubuntu or the macOS runner image, with the pinned Cap'n Proto source
from public GitHub and CLI dependencies from the public npm registry (`cli/package-lock.json`).

Two scripts divide the tests by measured time, so a new test needs no entry anywhere: `scripts/unit-tests.py` gives
each part of the unit tests whole test programs, and `tests/cluster/run.mjs --shard` gives each shard whole Compose
projects. The last job compares what ran with the full lists of CTest and of the cluster runner
(`scripts/check-parts.py`). It fails when a case ran in no part or in two, failed or was skipped.
`scripts/measure-parts.py` renews the measured times from the logs of green runs; do that when one part has become
much longer than the others.

The Linux jobs compile through [ccache](https://ccache.dev). Only the job `Compiler cache of main` saves the cache, on
each push to `main`, and pull requests only read it. The name of the cache contains the compiler, the compile flags and
the kernel pin, and ccache compares the compiler, the command and the content of every file for each object. A run
without a cache does the same, only slower.

A push to `main` does not repeat a run: when a green run of a pull request of this repository has tested exactly the
same tree in full, the run on `main` ends green and links to it (`scripts/find-tested-run.py`). It runs everything
when there is no such run, for example when `main` moved between the run and the merge, or after a pull request that
changes only documents.

### What runs at night

The [`Nightly`](.github/workflows/nightly.yml) workflow runs on `main` every night. **A red night is the first work of
the next day.** It can be started by hand (`gh workflow run nightly.yml`). These checks run there and not on a pull
request:

- `Ingress routing with ThreadSanitizer (linux-x86_64)`: `scripts/check-routing-tsan.sh`, all of it, with its controls
  and repetitions.
- `Build and unit tests (macos-arm64)`: the build with `scripts/build.sh` and the `check` target on macOS 26 arm64.

### Running the checks locally

To run the same checks locally on Ubuntu 24.04 x86-64 or arm64, install a current Node.js 22 release and run the
commands below from the repository root. Clang 19 uses the GCC 14 standard library headers for C++23 `<print>`
support. Set `KERNEL_DIR` to your unpacked kernel directory if you [built it from source](#building-the-kernel-from-source).

```bash
sudo apt-get update
sudo apt-get install -y --no-install-recommends \
  clang-19 libstdc++-14-dev cmake ninja-build libssl-dev libsqlite3-dev git curl ca-certificates python3
npm ci --prefix cli --registry=https://registry.npmjs.org
export CC=clang-19 CXX=clang++-19 CMAKE_BUILD_PARALLEL_LEVEL=4 WRANGLER_SEND_METRICS=false
kernel="${KERNEL_DIR:-$(python3 scripts/fetch-kernel.py)}"
bash scripts/build.sh -DCOWORKERD_TEST_WORKERD="$kernel/workerd" -DCOWORKERD_TEST_JUNIT="$PWD/build/test-results.xml"
cmake --build build --target check
```

The nightly workflow runs ingress routing, forwarding-loop, peer journal, and durable log thread CTests under Clang 19
ThreadSanitizer. To run this focused check on Ubuntu 24.04, install `llvm-19` and `libclang-rt-19-dev`
in addition to the build dependencies above and run `CXX=clang++-19 bash scripts/check-routing-tsan.sh`.
The script checks the sanitizer runtime, builds the node contract, forwarding-loop, and durability
test targets in a separate directory, and runs each journal case 20 times. It needs no packaged Workerd.

On macOS, install the Xcode Command Line Tools, CMake, Ninja, OpenSSL 3 and a current Node.js 22 release.
From the repository root, with OpenSSL installed through Homebrew:

```bash
npm ci --prefix cli --registry=https://registry.npmjs.org
export CMAKE_BUILD_PARALLEL_LEVEL=4 WRANGLER_SEND_METRICS=false
export OPENSSL_ROOT_DIR="$(brew --prefix openssl@3)"
bash scripts/build.sh -DCOWORKERD_TEST_WORKERD= -DCOWORKERD_TEST_JUNIT="$PWD/build/test-results.xml"
cmake --build build --target check
```

`scripts/build.sh` forwards its arguments to CMake. The tests include native node/configuration, durable log and
object store components, the four `cli-*` suites and `node-error-contract`; their individual names and results
appear in CTest's output and `build/test-results.xml`.

Linux CI caches the archive by its pinned SHA-256 and verifies it before registering these tests:

| CTest name | Required artifact |
| --- | --- |
| `node-log-redaction` | Patched `workerd`, for real Worker diagnostics |
| `node-child-memory` (Linux only) | Patched `workerd` and its sibling `coworkerd-threaded`, for actual child processes |
| `node-threaded-durable-storage-lifecycle` (Linux only) | Both kernel binaries, for same-object writes/reads, empty storage after actual child and node restarts, and unchanged configuration |
| `node-threaded-durable-process-memory` (Linux only) | Both kernel binaries, for prompt process-budget refusal and recovery after buffer and heap allocations, preserving stored values and child |
| `node-threaded-durable-reset-progress` (Linux only) | Both kernel binaries, for application-abort and CPU-reset recovery under HTTP retries within two seconds, with storage, neighbor and child preserved |
| `node-threaded-durable-cpu-events` (Linux only) | Both kernel binaries, for actual per-event CPU attribution during interleaved HTTP awaits and cumulative CPU enforcement on the original event |
| `node-threaded-durable-launch` (Linux only) | Both kernel binaries, for durable test-role negotiation and storage refusal |
| `node-threaded-durable-home-reservation` (Linux only) | Both kernel binaries, for home reservation before acknowledgement, refusal with all homes occupied, and credit return on cancellation |
| `node-threaded-durable-home-resource` (Linux only) | Both kernel binaries, for dynamic growth to six busy homes at the default ceiling, descriptor refusal, and return of home threads and their reservations |
| `node-threaded-durable-warm-copies` (Linux only) | Both kernel binaries, for reusing matching warm copies after idle retirement in reverse definition order while preserving stored state |
| `node-threaded-durable-load-cancel` (Linux only) | Both kernel binaries, for a cold load whose only HTTP caller disconnects: the load ends, and a different definition placed on that home runs its own code |
| `node-threaded-durable-http` (Linux only) | Both kernel binaries, for HTTP writes/reads, brief idle re-entry, and first requests after three idle retirement/wake cycles |
| `node-threaded-durable-rpc-events` (Linux only) | Both kernel binaries, for an independent RPC held by the actor input gate, nested calls to and from a peer during an await, and admission credit return |
| `node-threaded-durable-rpc-output-gate` (Linux only) | Both kernel binaries, for an RPC result held while a disposable SQLite write awaits confirmation and a separate read of the saved value |
| `node-threaded-durable-rpc-cpu` (Linux only) | Both kernel binaries, for interleaved RPC methods with independent CPU accounts, a cumulative limit across awaits, one tree reset and an intact neighbor |
| `node-threaded-durable-http-isolation` (Linux only) | Both kernel binaries, for HTTP input gates, interleaving during an await, caller cancellation with home lifecycle tracing, facet storage/lifecycle, and JavaScript/SQLite event CPU resets with a surviving neighboring actor |
| `node-threaded-durable-http-output-gate` (Linux only) | Both kernel binaries, for an HTTP response held behind delayed test-storage confirmation and the saved value after release |
| `node-threaded-durable-http-overlap` (Linux only) | Both kernel binaries, for 16 overlapping HTTP bodies on four facets, continued interleaving, exact event-credit return and resource samples |
| `node-threaded-durable-group-refusal` (Linux only) | Both kernel binaries, for one injected empty V8-group factory result, returned reservations, successful retry and the original child remaining ready |
| `node-threaded-durable-http-memory` (Linux only) | Both kernel binaries, for idle-first memory eviction, closed placement to another copy, and a hard isolate reset with the original child ready |
| `node-threaded-durable-placement` (Linux only) | Both kernel binaries, for busy-home cold placement and pinned existing actors under HTTP traffic |
| `node-threaded-durable-queues` (Linux only) | Both kernel binaries, for per-object mailbox count/byte bounds and returned event and descriptor credits |
| `node-threaded-durable-fd-limit` (Linux only) | Both kernel binaries, for bounded refusal before exhausting the child's file descriptors |
| `node-threaded-durable-memory-reservation` (Linux only) | Both kernel binaries, for bounded refusal at the admission memory reservation ceiling |

The disposable threaded fixture, its modes, environment variables and measurement commands are documented
in the header of [`node/threaded-durable-launch.test.mjs`](node/threaded-durable-launch.test.mjs).

At configure time `COWORKERD_TEST_WORKERD=auto` first looks for the verified installation on Linux, then for
`workerd/bazel-bin/src/workerd/server/workerd`. For the Linux child test, use a directory with both binaries
as siblings. An explicitly configured missing binary is an error. An empty `-DCOWORKERD_TEST_WORKERD=` selects
the kernel-independent suite. Use `-DCOWORKERD_TEST_WORKERD=auto` to restore automatic detection.

`native-error-contract` checks results from a separate native KJ test. It needs the patched workerd source tree,
the test log and a passing receipt with source hashes from that run. Configure `COWORKERD_NATIVE_SOURCE_DIR`,
`COWORKERD_NATIVE_TEST_LOG` and `COWORKERD_NATIVE_TEST_RECEIPT` to register it locally. The release archive
contains the two executables and their allowlist, so the hosted job does not run this verifier.

`main` requires **`Build and unit tests (linux-x86_64)`** from GitHub Actions before a pull request can be merged.

### Checking production callers

The **Production callers** job reports every missing production caller. Until the list is empty this job
runs alongside the required checks and does not decide their result. The count and entries must match
[`limit.txt`](scripts/production-calls/limit.txt) exactly. It records the Linux result in sorted order,
one path and name per line. A new entry fails even when another disappears. When resolving an entry,
remove its line in the same pull request. Other platforms can compile different code.

The job builds both daemons and the executables of `check` at `-O0` with one section per function.
Ninja identifies the translation units of the daemons. Clang records the header declarations they see
under `node/`, `apiserver/` and `common/`, including functions with no emitted code. A helper belongs
in a separate fixture header or behind a test-only compile flag if only tests need it.
After the linker drops unused sections, `llvm-nm` looks for each declaration in the daemons and the
tests. Instantiations of one template share a declaration. Overloads are checked separately.
A runtime switch can leave a linked path inactive. Constructing an object can keep its virtual methods
linked, and storing a function's address can keep it linked even if nothing calls it.

The same job follows references to exports in `cli/adapter.mjs` and `runtime/*.js` from the commands and
the embedded platform classes. Vendored R2 modules are outside this check. For work awaiting a connection,
put `// not yet used: #123` on the line with the name or immediately above it, replacing 123 with its open
issue. Reviewers check that completing that issue will connect this function. A standing roadmap issue
does not qualify. Remove the comment once the caller exists. CI rejects stale comments and closed issues.

On Ubuntu 24.04 with the build prerequisites above, use Clang 19, `libclang-19-dev`, `llvm-19-dev`,
Ninja 1.11 or newer and an authenticated `gh` for reading issues. Run from the repository root.

```sh
npm ci --prefix scripts/production-calls --ignore-scripts
CMAKE_BUILD_PARALLEL_LEVEL=4 bash scripts/production-calls/build.sh
NM=llvm-nm-19 python3 scripts/production-calls/test.py build/production-calls/collect.so
NM=llvm-nm-19 python3 scripts/production-calls/check.py build/production-calls
```

## Trying a change on a local cluster

On Linux with the build dependencies above and Docker installed, fetch the pinned kernel and build the daemons.
For a kernel you built from source, use the `KERNEL_DIR` set in the source-build instructions.

```bash
KERNEL_DIR="${KERNEL_DIR:-$(python3 scripts/fetch-kernel.py)}"
bash scripts/build.sh -DCOWORKERD_TEST_WORKERD="$KERNEL_DIR/workerd"
mkdir -p build/cluster/{bin,docker}
cp build/coworkerd build/coworkerd-apiserver build/coworkerd-launcher build/cluster/bin/
cp "$KERNEL_DIR/workerd" "$KERNEL_DIR/coworkerd-threaded" "$KERNEL_DIR"/allowlist/coworkerd-syscalls-*.txt build/cluster/bin/
cp docker/Dockerfile docker/entrypoint.sh build/cluster/docker/
export COWORKERD_VERSION=dev COWORKERD_PROJECT=coworkerd-dev
docker build --build-arg COWORKERD_VERSION="$COWORKERD_VERSION" -t "ghcr.io/coworkerd/coworkerd:$COWORKERD_VERSION" \
  -f build/cluster/docker/Dockerfile build/cluster
(cd docker && docker compose --profile cluster up -d --wait)
```

To follow the [quickstart](docs/guide/quickstart.md) from section 2 with the checkout's CLI, run
`npm ci --prefix cli --registry=https://registry.npmjs.org`, set `export COWORKERD_PACKAGE="$PWD"`, and define
`cowctl() { node "$COWORKERD_PACKAGE/cli/bin/cowctl.mjs" "$@"; }` in your shell. Deploy `examples/hello-world`,
call it through each node and read its logs. Run `(cd docker && docker compose --profile cluster down -v)`
to stop the cluster and remove its volumes. Without `--profile cluster` one node starts.

To try the release-package layout, use `scripts/release.sh <version>` and run Compose from
`build/release/<version>/coworkerd-<version>-linux-<arch>/docker`. On macOS this uses the Linux toolchain
container and requires a published archive for its Linux architecture. [docs/guide/install.md](docs/guide/install.md)
covers the configuration, the sandbox (sections 3 and 4: the default compose file runs workerd without it, a host
prepared as section 4 describes runs it with `docker-compose.sandbox.yml`) and operations.

The [cluster integration suite](tests/cluster/README.md) starts its own three-node cluster and object store. Use its
runner to check all cases, one case or a shard on Linux.

## What to test before a review

The hosted checks are the build, the unit and component tests and all cluster shards, on the pull request's merge
with its base branch (a part of a larger pull request: the Linux build with those tests, without the cluster). They
run on request, not on a push: one run when the pull request is about to merge
([Asking for the hosted run](#asking-for-the-hosted-run)). A review does not wait for them. Until then a change is
built and tested on its author's machine, and what is asked for there is small on purpose.

Asked for:

- **Before a push**: the targets the change touches build, and their unit and component tests pass.
- **A new or changed cluster case** passes when run by its name
  (`node tests/cluster/run.mjs "$kernel" <case>`; the runner gives each node its two-CPU quota). A case that reads
  logs or depends on timing is run three times.
- **New state that more than one thread reads or writes**: its tests join the ThreadSanitizer set
  (`scripts/check-routing-tsan.sh`). Run it before the review: the hosted run does that only at night.
- **A test of bytes that are stored in the bucket** has one mutation check: break the line the test is there for,
  see the test fail, restore the line. A stored format cannot be corrected after a release; everything else can.
- **A test that failed once and passed on a repeat** is named in the pull request. The review says whether it is
  settled before the merge.

The pull request says what was run and what came out, in a few lines. The output of a failing run goes into the pull
request or the issue.

Not asked for:

- A local run of the whole cluster suite. The hosted shards do that in parallel in the run before the merge.
- Repeat runs beyond the above, or a mutation check for any other test.
- Cases for several faults at once, for every order of events or for every timing of one fault. A change brings the
  case that shows its behavior; a wider fault set is written when its issue asks for it, usually before a release.
- Records of the host, hashes of the source or of built files, or archives of test output.
- Measurements, unless the issue asks for one. A reading an issue asks for is taken once, with its commands beside it.

Open the pull request as a draft as soon as there is something to read. A question is settled sooner on a draft than
after a long local run.

### Asking for the hosted run

Adding the `run-ci` label to a pull request starts one run on its current head, and the run takes the label off
again:

```sh
gh pr edit <number> --add-label run-ci
```

- A maintainer adds it when a review says the pull request can merge, and merges on a green run of that head. A push
  after that needs a new run.
- An author adds it when the work cannot go on without the Linux or cluster result, for example when a unit of a long
  draft is settled. Say in the pull request what the run is for. Do not ask for one after each push: all pull requests
  share the hosted machines, and a full run takes 19 of the 20 for about a quarter of an hour.
- For a pull request from a fork a maintainer adds the label. The run cannot take it off there, so the maintainer
  removes it before asking again.

## Taking an issue

Nobody is assigned work here. Anyone may take an open issue:

- The [roadmap](https://github.com/coworkerd/coworkerd/issues/23) lists what comes next, in order, and says which
  issues are taken. `help wanted` marks an issue that is ready and free to take; `not ready` marks one whose finish line
  is not written yet.
- To take one, say so in a comment on the issue, with a sentence on how you mean to do it. You need not wait for an
  answer. When two people take the same issue, the first comment counts.
- When the change touches a protocol, a stored format, or the isolation or the limits of Workers, describe the design
  on the issue and wait for a maintainer's answer before you write the code.
- When you stop, say so and link what you have. An issue whose taker has not written for a week is free again: ask on
  the issue, then take it.
- For something that is not on the list, open an issue first, or send the pull request if it is small.

## Sending a change

- `main` is protected: a change lands through a pull request that passes the repository's checks (listed above)
  and that a maintainer has approved
  ([.github/CODEOWNERS](.github/CODEOWNERS) lists the maintainers).
- A larger change starts as an issue that says what should change and when it is done; a small fix can go straight
  to a pull request. A pull request names the issue it closes.
- An issue's "Done when" list is its finish line. What you find beyond it becomes another issue, not more of the same
  pull request; a question the issue leaves open is asked in a comment on the issue.
- One change per pull request, with a description of what changes and why. Commit messages say what changed.
- Keep behavior changes and refactoring apart, and say in the description how you checked the change (for example
  the quickstart on a local cluster).
- Issues, pull requests, commit messages, code and comments are in English. Comments and documents say what holds
  for any reader on any machine: no names of your own hosts or paths, no references to notes kept outside this
  repository.
- After a review, add commits to the same branch instead of force-pushing it. A maintainer merges the pull request.
- The `/v1` API changes only by adding fields and endpoints until 1.0; changing or removing something in it needs a
  discussion first.
- Never commit credentials, keys or tokens, including test values that look real.
- Security issues are not reported in public issues: see [SECURITY.md](SECURITY.md).

## Sending a kernel change

See the [kernel contribution and archive workflow](docs/kernel.md#send-a-kernel-change).
