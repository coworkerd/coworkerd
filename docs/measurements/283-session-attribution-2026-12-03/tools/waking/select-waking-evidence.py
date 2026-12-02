import hashlib,json,re,sys
from pathlib import Path
def file_digest(stream,algorithm):
 h=hashlib.new(algorithm)
 with stream:
  for chunk in iter(lambda:stream.read(1024*1024),b''):h.update(chunk)
 return h

r=Path(sys.argv[1]);summary=json.loads((r/'scheduler-summary.json').read_text());result={}
for side,info in summary.items():
 d=next(r.glob('trial-*-'+side))/'scheduler';ids={info['nodeHostTid'],info['copyHostTid']};counts={}
 for name in ['sched','syscalls']:
  source=d/('syscalls-direct.txt'if name=='syscalls'else'sched.txt');dest=d/('selected-'+name+'-events.jsonl');n=0
  with source.open()as f,dest.open('w')as out:
   for lineNo,line in enumerate(f,1):
    if not line.strip():continue
    keep=False
    if name=='sched':
     if 'sched:sched_switch:'in line:
      m=re.search(r'prev_pid=(\d+).*next_pid=(\d+)',line);keep=bool(ids&set(map(int,m.groups())))
     elif 'sched:sched_waking:'in line or 'sched:sched_wakeup:'in line:
      m=re.search(r'\bpid=(\d+)',line);keep=int(m[1])in ids
    else:
     m=re.match(r'^\s*.*?\s+(-?\d+)/(-?\d+)\s+\[\d+\]\s+(\d+)\.(\d+):',line);assert m,line
     ns=int(m[3])*10**9+int(m[4].ljust(9,'0'));keep=info['windowNs'][0]-100000000<=ns<=info['windowNs'][1]+100000000
    if keep:out.write(json.dumps(dict(sourceLine=lineNo,text=line.rstrip('\n')),separators=(',',':'))+'\n');n+=1
  counts[name]=dict(sourceSha256=file_digest(source.open('rb'),'sha256').hexdigest(),selectedEvents=n,selectedSha256=file_digest(dest.open('rb'),'sha256').hexdigest())
 result[side]=counts
(r/'waking-evidence-selection.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result,indent=2))
