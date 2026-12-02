#!/bin/bash
set -euo pipefail
R=${COWORKERD_283_EVIDENCE:?set an absolute evidence directory}
mode=$1
output=$2
mkdir "$R/$output"
cp "$R/stage-inputs.json" "$R/$output/inputs.json"
cp "$R/client.mjs" "$R/$output/client.mjs"
mkdir "$R/$output/diagnostics"
touch "$R/$output/diagnostics/enable"
helper=full-stages.mjs
if [ "$mode" = wire ]; then touch "$R/$output/diagnostics/wire"; helper=session-messages.mjs; fi
cp "$R/$helper" "$R/$output/helper-used.mjs"
cp "$R/STAGE-PROTOCOL.md" "$R/$output/protocol-used.md"
python3 "$R/verify.py" > "$R/$output/original-input-verification.json"
docker stats --no-stream --format '{{json .}}' > "$R/$output/preflight-stats.jsonl"
python3 - "$R/$output" <<'PY'
import hashlib,json,subprocess,sys
from pathlib import Path
r=Path(sys.argv[1]);a=json.loads((r/'inputs.json').read_text())
assert sum(float(json.loads(x)['CPUPerc'].strip('%')) for x in (r/'preflight-stats.jsonl').read_text().splitlines())<5
for side in ['baseline','candidate']:
 x=a[side];d=x['diagnostic']
 assert subprocess.check_output(['git','-C',d['source'],'rev-parse','HEAD'],text=True).strip()==d['commit']
 assert not subprocess.check_output(['git','-C',d['source'],'status','--porcelain'],text=True).strip()
 for name,digest in x['binarySha256'].items():
  p=Path(x['kernel'] if name in ['workerd','coworkerd-threaded'] else x['bin'])/name
  assert hashlib.sha256(p.read_bytes()).hexdigest()==digest,(side,name)
PY
WRANGLER_SEND_METRICS=false "${NODE_BIN:-node}" "$R/$helper" "$R/$output" local
if [ "$mode" = stages ]; then python3 "$R/parse-full-stages.py" "$R/$output" > "$R/$output/parse.log"; fi
