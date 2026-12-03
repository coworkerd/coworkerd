from pathlib import Path
import re,json,struct,sys
root=Path(sys.argv[1]);log=Path(sys.argv[2]);lines=log.read_text().splitlines();mapping={};consumed={};sql=[];active={};holds=[];pending={}
for lineNo,line in enumerate(lines,1):
 m=re.search(r'\[reader-order-session\] boundary=(\S+) owner=(\d+) session=(\d+)',line)
 if m:mapping[m[1]]=m[3]
 m=re.search(r'\[sql-scope\] ns=(\d+) scope=(\S+) thread=(\d+) phase=(\S+)',line)
 if m:
  ns,scope,thread,phase=m.groups();key=(scope,thread);e=dict(ns=int(ns),line=lineNo,thread=thread)
  if phase=='begin':
   assert key not in active;active[key]=e
  else:
   a=active.pop(key);sql.append(dict(start=a,end=e,durationMs=(int(ns)-a['ns'])/1e6))
 m=re.search(r'\[reader-order\] ns=(\d+) boundary=(\S+) phase=(\S+) writing=(\d+) value=(\d+) detail=(\d+) thread=(\d+)',line)
 if m:
  ns,boundary,phase,writing,value,detail,thread=m.groups();e=dict(ns=int(ns),line=lineNo,session=mapping[boundary],thread=thread,kind=int(value),id=int(detail))
  if phase=='read-message':consumed.setdefault(e['session'],[]).append(e)
  if phase=='read-held':pending[boundary]=e
  if phase=='read-released':holds.append(dict(start=pending.pop(boundary),end=e))
frames={}
for session,cs in consumed.items():
 data=(root/f'session-{session}.bin').read_bytes();reads=json.loads((root/f'session-{session}-reads.json').read_text());envelopes=[json.loads(l) for l in (root/f'session-{session}-envelopes.jsonl').read_text().splitlines()];at=0;fs=[]
 while at<len(data):
  count=struct.unpack_from('<I',data,at)[0]+1;assert count<512
  lengths=struct.unpack_from('<'+'I'*count,data,at+4);size=((count+2)//2*8)+sum(lengths)*8;end=at+size;assert end<=len(data)
  arrived=next(x for x in reads if x['offset']+x['size']>=end)
  fs.append(dict(offset=at,size=size,arrivedNs=arrived['ns'],arrivedLine=arrived['line'],invocations=[x.decode() for x in re.findall(rb'"invocationId"\s*:\s*"([^"]+)"',data[at:end])]))
  at=end
 assert len(fs)==len(envelopes)==len(cs),(session,len(fs),len(envelopes),len(cs))
 for f,e,c in zip(fs,envelopes,cs):
  f.update(envelope=e,consumed=c)
  if 'call'in e:assert e['call']['questionId']==c['id'] and c['kind']==2
  if 'finish'in e:assert e['finish']['questionId']==c['id'] and c['kind']==4
 frames[session]=fs
out=[]
for h in holds:
 a,b=h['start'],h['end'];duration=(b['ns']-a['ns'])/1e6
 if duration<100:continue
 intervals=[s for s in sql if s['start']['thread']==a['thread'] and s['start']['ns']<b['ns'] and s['end']['ns']>a['ns']]
 coverage=sum(max(0,min(s['end']['ns'],b['ns'])-max(s['start']['ns'],a['ns'])) for s in intervals)/1e6
 after=[f for f in frames[a['session']] if f['consumed']['ns']>=b['ns']][:5]
 out.append(dict(hold=h,durationMs=duration,sqlCoverageMs=coverage,sqlScopes=len(intervals),longestSql=sorted(intervals,key=lambda x:x['durationMs'],reverse=True)[:3],nextFrames=after))
result=dict(frameCounts={k:len(v) for k,v in frames.items()},unfinishedSql=list(active.values()),holds=out)
(root/'buffered-sql-analysis.json').write_text(json.dumps(result,indent=2)+'\n')
for x in out:
 print('hold',x['hold']['start']['session'],x['durationMs'],'SQL',x['sqlCoverageMs'],'scopes',x['sqlScopes']);print([(next(iter(f['envelope'])),round((f['arrivedNs']-x['hold']['start']['ns'])/1e6,3),f['invocations'])for f in x['nextFrames']])
