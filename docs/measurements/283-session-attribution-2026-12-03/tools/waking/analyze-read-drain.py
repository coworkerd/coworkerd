import bisect,json,math,re,sys
from pathlib import Path
r=Path(sys.argv[1]);s=json.loads((r/'scheduler-summary.json').read_text())['candidate'];d=r/'trial-2-candidate/scheduler';groups=json.loads((r/'candidate-header-write-batches.json').read_text());fds={x['syscall']['fd']for x in groups.values()};assert len(fds)==1;fd=next(iter(fds));active=None;reads=[];pat=re.compile(r'^target \d+/(\d+) \[\d+\] (\d+)\.(\d+): raw_syscalls:(sys_enter|sys_exit): NR (\d+) (.*)$')
for l in(d/'syscalls-direct.txt').open():
 m=pat.fullmatch(l.rstrip());assert m;tid,sec,ns,kind,nr,args=m.groups()
 if int(tid)!=s['copyHostTid']or int(nr)!=63:continue
 ns=int(sec)*10**9+int(ns)
 if kind=='sys_enter':assert active is None;active=dict(enterNs=ns,fd=int(args[1:-1].split(',')[0],16))
 elif active is not None:
  active.update(exitNs=ns,result=int(args[2:]));
  if active['fd']==fd:reads.append(active)
  active=None
ends=[x['exitNs']for x in reads];bySeq={}
for l in(r/'candidate-call-wire-correlations.jsonl').open():
 x=json.loads(l)
 if not x['measured']:continue
 seq=str(x['ioSequences'][0]);bySeq.setdefault(seq,[]).append(x)
rows=[]
for seq,g in groups.items():
 i=bisect.bisect_right(ends,g['syscall']['enterNs'])-1;assert i>=0;x=reads[i];rows.append(dict(sequence=int(seq),calls=len(bySeq[seq]),lastHttpDecodeNs=max(c['httpDecodedNs']for c in bySeq[seq]),lastRead=x,write=g['syscall'],lastReadToWriteNs=g['syscall']['enterNs']-x['exitNs']))
(r/'candidate-read-drain.jsonl').write_text(''.join(json.dumps(x,separators=(',',':'))+'\n'for x in rows));v=sorted(x['lastReadToWriteNs']/1000 for x in rows);result=dict(headerWriteBatches=len(rows),latestReadReturnedEagain=sum(x['lastRead']['result']==-11 for x in rows),latestReadEndedAfterLastHttpDecode=sum(x['lastRead']['exitNs']>=x['lastHttpDecodeNs']for x in rows),readToWriteMedianUs=v[math.ceil(len(v)*.5)-1],readToWriteP99Us=v[math.ceil(len(v)*.99)-1]);(r/'read-drain-summary.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result,indent=2))
