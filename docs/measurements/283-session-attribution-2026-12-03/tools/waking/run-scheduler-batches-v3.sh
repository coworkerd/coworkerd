#!/bin/bash
set -euo pipefail
R=/evidence
OUT="$R/scheduler-batches-3"
python3 - "$OUT" <<'PY'
import json,hashlib,sys,subprocess
from pathlib import Path
r=Path(sys.argv[1]);assert (r/'diagnostics/enable').is_file() and (r/'diagnostics/wire').is_file();d=json.loads((r/'inputs.json').read_text())
for side in ['baseline','candidate']:
 for name,want in d[side]['binarySha256'].items():
  p=Path(d[side]['bin'] if name in ['coworkerd','coworkerd-apiserver','coworkerd-launcher'] else d[side]['kernel'])/name
  assert hashlib.sha256(p.read_bytes()).hexdigest()==want
stats=subprocess.check_output(['docker','stats','--no-stream','--format','{{json .}}'],text=True);(r/'preflight-stats.jsonl').write_text(stats)
assert sum(float(json.loads(x)['CPUPerc'].strip('%')) for x in stats.splitlines() if x.strip())<5
PY
WRANGLER_SEND_METRICS=false /runner/.nvm/versions/node/v26.2.0/bin/node "$OUT/helper-used.mjs" "$OUT" local
python3 "$R/extract-batch-stages.py" "$OUT"
python3 "$R/parse-full-stages.py" "$OUT" > "$OUT/stage-parse.log"
