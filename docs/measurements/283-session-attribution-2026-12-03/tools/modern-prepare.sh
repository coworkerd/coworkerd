#!/bin/bash
set -euo pipefail
ROOT=${COWORKERD_283_EVIDENCE:?set an absolute evidence directory}
docker run --rm --cpus=2 --memory=1g -v "$ROOT:/evidence" cow-b/283-profiler bash -ec '
clang-19 -shared -fPIC -O2 -g -o /evidence/heap-libs/lib283modern.so /evidence/modern-hook.c -ldl
for side in candidate accepted-before; do
 nm /evidence/inputs/$side/kernel/coworkerd-threaded > /evidence/heap-libs/$side.symbols
 nm -C /evidence/inputs/$side/kernel/coworkerd-threaded > /evidence/heap-libs/$side.demangled
 done
'
python3 - "$ROOT" <<'PY'
from pathlib import Path
import sys
r=Path(sys.argv[1])
for side in ['candidate','accepted-before']:
 lines=(r/'heap-libs'/f'{side}.demangled').read_text().splitlines()
 names=['tcmalloc::MallocHook::AddNewHook(', 'tcmalloc::MallocHook::AddDeleteHook(']
 result=[]
 for name in names:
  matches=[l.split()[0] for l in lines if name in l]
  assert len(matches)==1,(name,matches);result.append(matches[0])
 for name in ['malloc','free']:
  matches=[l.split()[0] for l in lines if l.split()[-1]==name]
  assert len(matches)==1,(name,matches);result.append(matches[0])
 (r/'heap-libs'/f'{side}.offsets').write_text(' '.join(result)+'\n')
 print(side,result)
PY
