#!/bin/bash
set -euo pipefail
R=/evidence
LABEL=${1:?capture directory name}
docker run --rm --cpuset-cpus=6-9 --cpus=2 --memory=2g -v "$R:/evidence" cow-b/283-profiler python3 /evidence/decode-scheduler.py "/evidence/$LABEL"
python3 "$R/analyze-scheduler.py" "$R/$LABEL"
python3 "$R/analyze-blocked.py" "$R/$LABEL"
