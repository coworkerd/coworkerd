#!/bin/bash
set -euo pipefail
R=/evidence
LABEL=${1:?capture name}
D="$R/$LABEL"
for f in "$D"/trial-*/scheduler/*.data; do python3 "$R/check-perf-records.py" "$f"; done
python3 - "$D" <<'PY'
import json,sys
from pathlib import Path
for p in Path(sys.argv[1]).glob('trial-*/scheduler/*.integrity.json'):
 x=json.loads(p.read_text());assert not x['duplicateSamples']and not x['lostRecords']and not x['schedulerDiscontinuities'],str(p)
PY
for side in trial-1-baseline trial-2-candidate; do
 docker run --rm --cpuset-cpus=6-9 --cpus=2 --memory=2g -v "$R:/evidence" cow-b/283-profiler perf script --ns -F trace:comm,pid,tid,cpu,time,event,trace -i "/evidence/$LABEL/$side/scheduler/sched.data" > "$D/$side/scheduler/sched.txt" 2> "$D/$side/scheduler/sched-script.stderr"
 python3 "$R/decode-syscalls-direct.py" "$D/$side/scheduler/syscalls.data"
done
python3 "$R/analyze-scheduler-direct.py" "$D" > "$D/scheduler-analysis.log" 2>&1
python3 - "$D" <<'PY'
import json,sys
from pathlib import Path
r=Path(sys.argv[1]);s=json.loads((r/'scheduler-summary.json').read_text())
for side,x in s.items():
 d=next(r.glob('trial-*-'+side))/'scheduler';tids=json.loads((d/'syscall-selected-tids.json').read_text());assert x['nodeHostTid']in tids and x['copyHostTid']in tids
PY
bash "$R/decode-batch-wire.sh" "$LABEL" > "$D/wire-decode.log" 2>&1
python3 "$R/join-batch-wire-v2.py" "$D" > "$D/wire-join.log" 2>&1
python3 "$R/analyze-waking-direct-v3.py" "$D" > "$D/waking-analysis.log" 2>&1
python3 "$R/analyze-waking-scheduler-only.py" "$D" > "$D/waking-scheduler-only.log" 2>&1
python3 "$R/analyze-wake-batches.py" "$D" > "$D/wake-batch-analysis.log" 2>&1
python3 "$R/annotate-outstanding.py" "$D" > "$D/outstanding-analysis.log" 2>&1
