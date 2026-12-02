#!/bin/bash
set -euo pipefail
R=/evidence
LABEL=${1:?capture directory}
python3 "$R/prepare-batch-wire.py" "$R/$LABEL"
for SIDE in baseline candidate; do
 docker run --rm --cpuset-cpus=6-9 --cpus=2 -v "$R:/evidence" cow-b/283-profiler /evidence/rpc-stream-summary "/evidence/$LABEL/$SIDE-wire-frames.bin" > "$R/$LABEL/$SIDE-wire-envelopes.jsonl"
done
