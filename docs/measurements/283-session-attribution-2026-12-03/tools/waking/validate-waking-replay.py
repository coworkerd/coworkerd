import gzip,json,subprocess,sys,tempfile
from pathlib import Path
p=Path('/runner/codes/coworkerd-283-attribution/docs/measurements/283-session-attribution-2026-12-03');base=p/'raw/scheduler-batches-3'
def read(f):return f.read_bytes()if f.exists()else gzip.decompress(Path(str(f)+'.gz').read_bytes())
with tempfile.TemporaryDirectory(prefix='cow283-waking-replay-')as tmp:
 t=Path(tmp);(t/'scheduler-summary.json').write_bytes(read(base/'scheduler-summary.json'));script=t/'analyze.py';script.write_bytes(read(p/'tools/waking/analyze-waking-direct-v4.py'))
 for side in['baseline','candidate']:
  name='trial-'+('1'if side=='baseline'else'2')+'-'+side;d=t/name/'scheduler';d.mkdir(parents=True);source=base/name/'scheduler'
  for kind,dest in [('sched','sched.txt'),('syscalls','syscalls-direct.txt')]:
   data=read(source/('selected-'+kind+'-events.jsonl'));(d/dest).write_text(''.join(json.loads(l)['text']+'\n'for l in data.splitlines()))
 subprocess.run([sys.executable,str(script),str(t)],stdout=subprocess.DEVNULL,check=True)
 result=[]
 for side in['baseline','candidate']:
  name='trial-'+('1'if side=='baseline'else'2')+'-'+side;rel=Path(name)/'scheduler/waking-intervals.jsonl';actual=[json.loads(l)for l in(t/rel).read_text().splitlines()];expected=[json.loads(l)for l in read(base/rel).splitlines()];assert actual==expected,side;result.append(dict(side=side,allSleepWakingActivationRunRowsReproduced=True,allBlockedAndWakerSyscallFieldsReproduced=True,rows=len(actual)))
 assert json.loads((t/'waking-summary.json').read_text())==json.loads(read(base/'waking-summary.json'))
(p/'waking-replay-validation.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result))
