import gzip,hashlib,json
from pathlib import Path
r=Path(__file__).parent
p=Path('/runner/codes/coworkerd-283-attribution/docs/measurements/283-session-attribution-2026-12-03')
m=json.loads((p/'artifact-provenance.json').read_text()); seen={x['source'] for x in m}
def put(f,dest):
 rel=str(f.relative_to(r)); assert rel not in seen
 raw=f.read_bytes(); data=raw.decode().replace(str(r),'/evidence').replace('/runner','/runner').encode()
 decoded=hashlib.sha256(data).hexdigest()
 if len(data)>60000:data=gzip.compress(data,mtime=0);dest+='.gz'
 q=p/dest;q.parent.mkdir(parents=True,exist_ok=True);q.write_bytes(data)
 m.append(dict(source=rel,originalSha256=hashlib.sha256(raw).hexdigest(),published=dest,decodedSha256=decoded,publishedSha256=hashlib.sha256(data).hexdigest(),selection=False));seen.add(rel)
for d in ['flush-later-kernel','flush-control-kernel','flush-now-kernel','flush-test-markers','flush-test-markers-verbose','flush-credit-audit','flush-kernel-build-1','flush-control-build-1','flush-now-kernel-build-1','flush-test-markers-window-1','flush-test-markers-window-2','flush-credit-audit-window-1']:
 for f in sorted((r/d).glob('*')):
  if f.is_file():put(f,'raw/'+str(f.relative_to(r)))
for n in ['build-flush-kernel.sh','build-flush-control.sh','build-flush-now-kernel.sh','run-flush-test-markers.sh','run-flush-credit-audit.sh','flush-streaming-test-markers.patch','flush-credit-audit.patch','flush-credit-audit-test.c++','package-flush-tests.py']:
 put(r/n,'tools/flush/'+n)
(p/'artifact-provenance.json').write_text(json.dumps(m,indent=2)+'\n')
print('mappings',len(m))
