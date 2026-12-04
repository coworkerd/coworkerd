#!/bin/bash
set -euo pipefail
STATE="$1"
python3 - "$STATE" <<'PY'
import hashlib,json,subprocess,sys
from pathlib import Path
r=Path(sys.argv[1]); d=json.loads((r/'inputs.json').read_text());verified=[]
for side in ['baseline','candidate']:
 for name,want in d[side]['binarySha256'].items():
  p=Path(d[side]['bin'] if name in ['coworkerd','coworkerd-apiserver','coworkerd-launcher'] else d[side]['kernel'])/name
  got=hashlib.sha256(p.read_bytes()).hexdigest();assert got==want,(name,got,want);verified.append([side,name,got])

(r/'verified-binaries.json').write_text(json.dumps(verified,indent=2)+'\n')
stats=subprocess.check_output(['docker','stats','--no-stream','--format','{{json .}}'],text=True)
(r/'preflight-containers.jsonl').write_text(stats)
cpu=sum(float(json.loads(x)['CPUPerc'].strip('%')) for x in stats.splitlines() if x.strip())
assert cpu<5,cpu
PY
set +e
COWORKERD_CLUSTER_RELEASE_IMAGE=sha256:ed8eb5fd6db5e22025db2a73ab1065602160d88755d9e1c6ad16ff282b815801 WRANGLER_SEND_METRICS=false LOCAL_ROOT/.nvm/versions/node/v26.2.0/bin/node "$STATE/http-experiments.mjs" "$STATE" local
code=$?
set -e
python3 - "$STATE" <<'PYVERIFY'
import hashlib,json,sys
from pathlib import Path
r=Path(sys.argv[1]);d=json.loads((r/'inputs.json').read_text());verified=[]
for side in ['baseline','candidate']:
 for name,want in d[side]['binarySha256'].items():
  p=Path(d[side]['bin'] if name in ['coworkerd','coworkerd-apiserver','coworkerd-launcher'] else d[side]['kernel'])/name
  got=hashlib.sha256(p.read_bytes()).hexdigest();assert got==want;verified.append([side,name,got])
(r/'post-verified-binaries.json').write_text(json.dumps(verified,indent=2)+'\n')
PYVERIFY
python3 LOCAL_ROOT/.local/share/cow-b/pre-review/317-evidence/summarize.py "$STATE" > "$STATE/summary.log"
exit "$code"
