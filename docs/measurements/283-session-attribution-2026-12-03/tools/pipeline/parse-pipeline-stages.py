import collections,json,math,struct,sys
from pathlib import Path
r=Path(sys.argv[1]);windows=[json.loads(l) for l in (r/'windows.jsonl').read_text().splitlines()]
names={1:'child.open-decoded',2:'child.dispatcher-prepared',3:'child.http-decoded',4:'child.entry-request',5:'child.js-enter',6:'child.js-sync-return',7:'child.js-resolved',8:'child.headers-offered',9:'child.body-complete'}
pairs=[('node.received','node.open-runtime-send'),('node.open-runtime-send','child.open-decoded'),('child.open-decoded','child.dispatcher-prepared'),('child.dispatcher-prepared','child.http-decoded'),('node.http-dispatch','child.http-decoded'),('child.http-decoded','child.entry-request'),('child.entry-request','child.js-enter'),('child.js-enter','child.js-sync-return'),('child.js-sync-return','child.js-resolved'),('child.js-resolved','child.headers-offered'),('child.headers-offered','node.workerd-headers'),('child.headers-offered','child.body-complete'),('node.workerd-headers','node.response-end'),('node.received','node.response-end')]
def quantile(v):
 v=sorted(v);n=len(v);assert n
 return {'n':n,'medianMicros':v[math.ceil(n*.5)-1]/1000,'p99Micros':v[math.ceil(n*.99)-1]/1000,'meanMicros':sum(v)/n/1000,'minMicros':v[0]/1000}
out={}
for w in [x for x in windows if x.get('type')=='window-status']:
 side=w['side'];assert w['exit']==0,w
 begin,end=map(int,w['measured']['windowNs']);calls={};rings=[]
 for line in (r/(side+'-path-time.log')).open():
  if '[path-time] ' not in line:continue
  row=json.loads(line.split('[path-time] ',1)[1]);stages={s['stage']:s['elapsedMicros'] for s in row['stages']}
  if row['kind']!='ingress':continue
  absolute=row['startedMonotonicMicros']*1000
  if not begin<=absolute+stages['received']*1000<=end:continue
  identity=row['invocationId'];assert identity not in calls;assert len(stages)==len(row['stages'])
  calls[identity]={'stages':{'node.'+k:absolute+v*1000 for k,v in stages.items()},'child':{}}
 assert len(calls)==w['measured']['n'],(side,len(calls),w['measured']['n'])
 for path in sorted((r/(side+'-stage-records')).glob('cow283-stage-*.bin')):
  with path.open('rb') as f:
   magic,count,overflow,pid,tid,capacity=struct.unpack('<6Q',f.read(48));assert magic==0x28357001 and overflow==0 and count<=capacity
   assert path.stat().st_size==4096+128*count
   rings.append({'file':path.name,'count':count,'pid':pid,'tid':tid,'overflow':overflow})
   f.seek(4096);previous=0
   for seq in range(count):
    ns,cpu,index,kind,length,identity=struct.unpack('<QQQII96s',f.read(128));assert index==seq and kind in names and ns>=previous and length<96;previous=ns
    assert identity[length:]==b'\0'*(96-length);identity=identity[:length].decode()
    if identity not in calls:continue
    row=calls[identity];assert kind not in row['child'],(identity,kind)
    row['child'][kind]={'ns':ns,'cpuNs':cpu,'pid':pid,'tid':tid};row['stages'][names[kind]]=ns
 copies=collections.Counter()
 for identity,row in calls.items():
  assert set(row['child'])==set(names),(identity,set(row['child']))
  tids={(x['pid'],x['tid']) for x in row['child'].values()};assert len(tids)==1,(identity,tids)
  copies[str(next(iter(tids)))]+=1
 values={}
 for a,b in pairs:
  v=[row['stages'][b]-row['stages'][a] for row in calls.values()];assert min(v)>=0,(side,a,b,min(v))
  values[a+' -> '+b]=quantile(v)
 if side in ['baseline','candidate']:
  v=[row['stages']['node.open-runtime-response']-row['stages']['child.dispatcher-prepared'] for row in calls.values()];assert min(v)>=0
  values['child.dispatcher-prepared -> node.open-runtime-response']=quantile(v)
 out[side]={'n':len(calls),'callsPerCopy':dict(copies),'rings':rings,'stages':values,'semantics':'decoded means RPC handler entry, prepared means results constructed before return, headers-offered means HTTP Response.send entry, body-complete means entry.request continuation; these are not raw socket completion events. Node response-end is its terminal continuation after writes.'}
 with (r/(side+'-correlated-stages.jsonl')).open('w') as f:
  for identity,row in calls.items():f.write(json.dumps({'invocationId':identity,**row},separators=(',',':'))+'\n')
(r/'full-stage-summary.json').write_text(json.dumps(out,indent=2)+'\n');print(json.dumps(out,indent=2))
