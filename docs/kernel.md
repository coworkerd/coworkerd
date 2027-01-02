# Workerd kernel

[Coworkerd's workerd fork](https://github.com/coworkerd/workerd) owns the kernel source and history. The
product's [kernel pin](../kernel/artifacts.json) records the full fork commit, its Git tree, the GitHub
pre-release tag and the SHA-256 of each published Linux archive.

## Send a kernel change

1. Branch from the fork's default branch and open a PR there. Review the kernel code in that PR. Keep
   the fork PR and companion product PR linked when the change also needs product code or tests.
   Before the build is asked for, the change has passed in full on one architecture, and the PR says
   so with the commands and their results: the kernel's tests, the product's tests against the new
   kernel, the whole cluster suite, and the profile, observe and enforce steps of
   `scripts/test-hosted-kernel.sh`. A run of selected cases does not stand in for it. A machine with a
   warm build tree does all of this faster than the hosted runners, which compile on four cores.
   The pass covers what this repository's own check runs, because a case that only fails there costs
   a round of forty minutes each time. So when the change comes with product code or tests, it also
   includes the macOS build with its unit tests, and the cluster suite once with the node containers
   held to four CPUs, which is what a hosted runner has. The cases that need the kernel's ordinary
   test binary are selected by name and are not part of the default suite: run them and name them in
   the result. A new or changed wait in a test names the state it waits for, and that state cannot
   already hold before the event it stands for.
2. After review, dispatch **Build Linux kernel archives** from product `main` with the workerd PR
   number and its full reviewed head SHA. The build checks the head, builds and tests both Linux
   architectures, profiles the threaded executable and packages the same binaries. Use the optional
   product source SHA to test a companion product change. The build is run once for a change, to
   make its archives: it is not where defects are looked for, and a failed build goes back to a
   reproduction on the author's side. Re-running only the failed job of a build does not give
   archives, because the assembling job does not see the other architecture's archive from the first
   attempt: dispatch the build again. `full_cluster` also runs the product suite on both
   architectures and belongs to release verification; between releases the product PR's own checks
   run the suite with the new pin. [Build workflow](https://github.com/coworkerd/coworkerd/actions/workflows/kernel-build.yml)
3. Merge the workerd PR with a merge commit. The reviewed head stays in the default branch's history,
   so its archive can be used as built. After a successful build and the merge, dispatch **Publish
   Linux kernel archives** from product `main` with the run ID, attempt, product SHA and fork SHA from
   the build summary. Publication checks both archives against the run and the fork commit and tree.
   [Publish workflow](https://github.com/coworkerd/coworkerd/actions/workflows/kernel-publish.yml)
4. Open or update the product PR with the digest from each published archive, the release tag, fork
   commit and Git tree in `kernel/artifacts.json`, plus the product changes and tests. Product CI
   checks the fork's current default branch history and verifies the archive bytes and their build
   records before running the product tests. An architecture without a published archive has a null
   digest. A product release requires archives for both architectures.

When companion product code relies on the new kernel behavior, land that code and the published pin
in the same product change. Roll back the pin and the dependent product code together.

Check stored values in both directions when changing serializers. For example, the kernel in
0.7.20 (`2b62d12705`) cannot read a `QuotaExceededError` instance written by
[the workerd v1.20261229.1 sync](https://github.com/coworkerd/workerd/commit/668368102394be037c52ac2f5a92e7c4e02fbe6f).
This can also break a list that includes the key. While an older kernel can still
serve requests or be restored, store [plain error records](guide/durable-objects.md#storing-exception-details).
If such instances have already been written, use the newer reader to convert them before rolling
back. Verify both `get()` and `list()` with the older reader on a copy of the data.

When [upstream's DOMException self-reference test](https://github.com/cloudflare/workerd/blob/8163594ee5ed57aa893f56ef5609473600e993f0/src/tests/dom-exception/serialization.js#L126-L161)
changes, recheck storage and WebSocket attachments separately. A write should either round-trip
or fail before replacing the previous value. Check direct and nested references, ordinary cycles,
shared references and a read after restarting the nodes.

The hosted tag takes the form `kernel-<commit-prefix>-run-<id>-<attempt>`. Each build attempt has its
own tag and the publisher resumes interrupted drafts using the exact same archive bytes. The scheduled
Bazel cache jobs compile for reuse and create no release assets. They skip the first pin, which already
has both 0.6.0 archives. A product PR moving the pin uses the published archives.

The allowlist generator adds the reviewed [host-dependent calls](../scripts/syscall-host-variants.json)
to both tables on the listed architecture. The build log and `allowlist.json` record whether the
profile observed each call. The same x86-64 protection-key calls are included regardless of whether
the archive runner can allocate a key.

For local builds and profiles, see [Building the kernel from source](../CONTRIBUTING.md#building-the-kernel-from-source).
`scripts/package-kernel.py` writes the base tag `kernel-<commit-prefix>` for a local build, the
archive, and `SHA256SUMS`. The package, install and release commands verify the expected commit and
tree for that archive. To install from a local mirror, use the published asset of the selected pin
with `scripts/fetch-kernel.py --local-dir DIR` or `scripts/release.sh --kernel-dir DIR`.

## The first pin

The 0.6.0 archives predate the commit field in `kernel.json`. Both name workerd tree
`d848093334e390d73876f1d3a1c33e9ba0c4775e` and product build source
`6e2f1f67fc71f080be30738fe735e3506303eaba`. Replaying the complete series at that product
revision gives the same Git tree as fork commit `0066610062c54d89c5cc4166665039fcb999c6e0`.
The fetcher accepts that mapping for the original release tag and both original archive digests.
[Build attempt](https://github.com/coworkerd/coworkerd/actions/runs/46151891893/attempts/1)
· [Published archives and SHA256SUMS](https://github.com/coworkerd/coworkerd/releases/tag/kernel-v1.20261114.1-74e5fd2112ec-run-46151891893-1)
· [Fork commit](https://github.com/coworkerd/workerd/commit/0066610062c54d89c5cc4166665039fcb999c6e0)

To reproduce the tree check, check out the linked fork commit, fetch upstream tag `v1.20261114.1`
into that checkout and run the
[original replay checker](https://github.com/coworkerd/coworkerd/blob/6e2f1f67fc71f080be30738fe735e3506303eaba/scripts/workerd-patches.py)
from the product build-source checkout with `check --checkout PATH_TO_FORK`. Its `expectedTree`
and `actualTree` match the `workerdTree` in the two archives' `kernel.json` records.

The previous source layout and kernel design notes are available in the [0.6.0 patch notes](https://github.com/coworkerd/coworkerd/blob/6e2f1f67fc71f080be30738fe735e3506303eaba/patches/README.md).
