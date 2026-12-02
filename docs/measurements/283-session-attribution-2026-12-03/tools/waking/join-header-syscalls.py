import bisect,collections,json,math,re,sys
from pathlib import Path
r=Path(sys.argv[1]);s=json.loads((r/'scheduler-summary.json').read_text())['candidate'];d=r/'trial-2-candidate/scheduler';targets=json.loads((d/'targets.json').read_text());before=next(x['fds']for x in json.loads((d/'host-map-before.json').read_text())if x['pid']==x['tid']==targets['child']);after=next(x['fds']for x in json.loads((d/'host-map-after.json').read_text())if x['pid']==x['tid']==targets['child']);calls=[json.loads(l)for l in(r/'candidate-call-wire-correlations.jsonl').open()];connections={x['connection']for x in calls if x['measured']};assert len(connections)==1;connection=next(iter(connections));groups={}
for l in(r/'candidate-wire-frames.jsonl').open():
 x=json.loads(l)
 if x['connection']!=connection or x['direction']!='write':continue
 assert len(x['ioSequences'])==1,x
 seq=x['ioSequences'][0];g=groups.setdefault(seq,dict(firstCaptureNs=x['firstChunkNs'],lastCaptureNs=x['lastChunkNs'],completionNs=x['writeCompletionNs'],bytes=0,frames=0));g['firstCaptureNs']=min(g['firstCaptureNs'],x['firstChunkNs']);g['lastCaptureNs']=max(g['lastCaptureNs'],x['lastChunkNs']);assert g['completionNs']==x['writeCompletionNs'];g['bytes']+=x['length'];g['frames']+=1
writes=[];active=None;pat=re.compile(r'^target \d+/(\d+) \[\d+\] (\d+)\.(\d+): raw_syscalls:(sys_enter|sys_exit): NR (\d+) (.*)$')
for l in(d/'syscalls-direct.txt').open():
 m=pat.fullmatch(l.rstrip());assert m
 tid,sec,ns,kind,nr,args=m.groups()
 if int(tid)!=s['copyHostTid']or int(nr)!=66:continue
 ns=int(sec)*10**9+int(ns)
 if kind=='sys_enter':assert active is None;active=dict(enterNs=ns,fd=int(args[1:-1].split(',')[0],16))
 elif active is not None:active.update(exitNs=ns,result=int(args[2:]));writes.append(active);active=None
starts=[x['enterNs']for x in writes];rows=[];used={}
for x in calls:
 if not x['measured']:continue
 assert len(x['ioSequences'])==1;seq=x['ioSequences'][0];g=groups[seq];assert g['completionNs']is not None;i=bisect.bisect_left(starts,g['lastCaptureNs']);ws=[]
 while i<len(writes)and writes[i]['enterNs']<=g['completionNs']:
  w=writes[i]
  if before.get(str(w['fd']))==after.get(str(w['fd']))and before.get(str(w['fd']),'').startswith('socket:'):ws.append(w)
  i+=1
 assert len(ws)==1,(seq,g,ws);w=ws[0];assert w['result']==g['bytes'],(seq,w,g);assert w['exitNs']<=g['completionNs'];used[seq]=dict(**g,syscall=w,fdTarget=before[str(w['fd'])]);rows.append(dict(invocationId=x['invocationId'],sequence=seq,headersOfferedNs=x['headersOfferedNs'],socketWriteEnterNs=w['enterNs'],socketWriteExitNs=w['exitNs'],nodeHeadersNs=x['nodeHeadersNs']))
(r/'candidate-header-socket-joins.jsonl').write_text(''.join(json.dumps(x,separators=(',',':'))+'\n'for x in rows));(r/'candidate-header-write-batches.json').write_text(json.dumps(used,indent=2)+'\n');summary=dict(calls=len(rows),writeBatches=len(used),allBatchesExactlyOnePositiveWritev=True,allWriteBytesEqualCapturedRpcFrameBytes=True)
for a,b in [('headersOfferedNs','socketWriteEnterNs'),('socketWriteEnterNs','nodeHeadersNs')]:
 v=sorted((x[b]-x[a])/1000 for x in rows);assert min(v)>=0;summary[a+' -> '+b]=dict(medianUs=v[math.ceil(len(v)*.5)-1],p99Us=v[math.ceil(len(v)*.99)-1])
(r/'header-socket-join-summary.json').write_text(json.dumps(summary,indent=2)+'\n');print(json.dumps(summary,indent=2))
