# U1 autonomous alarms

This is a local, disposable three-node exercise for #1051. It has no deployment URL option.
Use Node 22, the repository CLI dependencies and a running Podman machine with native Linux
images already present. Run from the repository root.

    node --test tests/cluster/u1-alarms/check.test.mjs
    node tests/cluster/u1-alarms/podman.mjs --old "$OLD" --candidate "$NEW" --image "$BASE" --smoke

Remove `--smoke` for the full run. Save stdout for the phase times, binary hashes, observed
publication positions, individual alarm times and final counts. A smoke pass only checks
the apparatus using two initial small logs per object. It cannot satisfy the long-history gate.

* OLD points to the verified unpacked Linux 0.7.2 release. NEW points to the same layout for
  the commit being tested. Each needs `docker/entrypoint.sh` and the following under `bin/`:
  `coworkerd`, `coworkerd-launcher`, `coworkerd-apiserver`, `coworkerd-threaded` and the matching
  `coworkerd-syscalls-{startup,steady}.txt`. A development build reports an unknown revision,
  so retain the exact source commit and build hashes separately. Use the kernel pinned by each build.
* BASE is a local Linux image with the runtime libraries for both packages, a POSIX shell,
  coreutils and the entrypoint dependencies. The other local images are Node 22 trixie and
  the SeaweedFS digest pinned in the repository. No image is pulled. The fixture creates
  its own network, volumes and credentials, publishes only random loopback ports and
  removes its own test resources on exit. Failure logs stay local under build/.
* The control plane stays on 0.7.2. One object per initial preferred owner gets 48 rounds
  of 64 separately acknowledged writes on 0.7.2. The loader waits for real log files
  in the test bucket. At the release's default interval this alone takes about 24 minutes.
* The only operations on the objects after arming are alarms until the final reads.
  Each tick schedules the next one two seconds after it actually fires. The handler
  overwrites a bounded scratch row as well as appending the counter. This makes log bytes
  grow faster than the database. Overdue alarms need not catch up on a fixed wall-clock grid.
* Each roll drains one node, keeps its volume and identity, replaces its binaries, checks
  the new instance and waits for three-way membership. Candidate nodes use the repository
  test upload policy to accelerate publication. First favor merges, then switch to snapshots
  on a second roll. The fixture requires an actual new log1 and a snapshot beyond that merge
  for every object. It rolls once more to exercise alarms after a cold restart.
* A pass requires complete, unchanged seed contents, consecutive counters, the original due
  time, every due-time link, a matching outstanding alarm and autonomous ticks in each
  observation window. The observer watches local daemon logs for the next scheduled
  time on every root, allowing an extra three minutes for late takeover before reporting
  missing evidence. It never probes an object to make it wake up. The final SQL rows
  prove actual execution and measure lateness. The observation budget is a test limit.

## Node logs

For release validation append `--log-kinds /absolute/path/to/log-kinds.py` using the reviewed
#1068 script with its matching known-kinds.json beside it. Run its self-test first.
The runner saves each node generation with timestamps after draining it, before removal.
It keeps storage running through the final node drains. The private build/<project> directory
contains the raw streams, exact stop windows and, with the option, the table, JSON counts
and proposed new kinds. Review NEW kinds and regular runs even on a successful exit.
Share only the reviewed counts, windows and explanations. Never post the raw streams.
