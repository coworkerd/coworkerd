#!/bin/bash
set -euo pipefail
ROOT=${COWORKERD_283_EVIDENCE:?set an absolute evidence directory}
python3 "$ROOT/symbolize-modern.py" "$ROOT"
docker run --rm --cpus=2 --memory=2g -v "$ROOT:/evidence" cow-b/283-profiler bash -ec '
for dir in /evidence/modern-*-1 /evidence/modern-*-2 /evidence/node-heap-*-1; do
 test -f "$dir/addresses.txt" || continue
 case "$dir" in *-baseline-*) side=accepted-before;; *) side=candidate;; esac
 case "$dir" in *node-heap*) binary=bin/coworkerd;; *) binary=kernel/coworkerd-threaded;; esac
 timeout -k 2 60 addr2line -a -f -C -i -e /evidence/inputs/$side/$binary < "$dir/addresses.txt" > "$dir/symbols.txt"
done
'
