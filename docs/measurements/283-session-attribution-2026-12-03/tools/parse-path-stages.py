import collections,json,math,sys
from pathlib import Path
r=Path(sys.argv[1]);windows=[json.loads(l) for l in (r/'windows.jsonl').read_text().splitlines()];out={}
pairs=[('received','open-runtime-send'),('open-runtime-send','open-runtime-response'),('open-runtime-response','http-dispatch'),('http-dispatch','workerd-headers'),('workerd-headers','response-end'),('received','response-end')]
for w in [x for x in windows if x.get('type')=='window-status']:
 side=w['side'];assert w['exit']==0,w
 begin,end=map(int,w['measured']['windowNs']);events=[];seen=set();late=[]
 for line in (r/(side+'-path-time.log')).open():
  if '[path-time] ' not in line:continue
  row=json.loads(line.split('[path-time] ',1)[1]);stages={s['stage']:s['elapsedMicros'] for s in row['stages']}
  if row['kind']!='ingress':continue
  absolute=row['startedMonotonicMicros']*1000
  if not begin<=absolute+stages['received']*1000<=end:continue
  assert row['invocationId'] not in seen;seen.add(row['invocationId'])
  assert len(stages)==len(row['stages']),row
  finished=absolute+stages['response-end']*1000
  if finished>end:late.append((finished-end)/1000)
  events.append(row)
 assert len(events)==w['measured']['n'],(side,len(events),w['measured']['n'])
 values={}
 for a,b in pairs:
  differences=[]
  for row in events:
   stages={s['stage']:s['elapsedMicros'] for s in row['stages']};assert a in stages and b in stages
   differences.append(stages[b]-stages[a])
  assert min(differences)>=0,(side,a,b,min(differences))
  differences.sort();n=len(differences)
  values[a+' -> '+b]={'n':n,'medianMicros':differences[math.ceil(n*.5)-1],'p99Micros':differences[math.ceil(n*.99)-1],'meanMicros':sum(differences)/n}
 out[side]={'completed':len(events),'responseEndContinuationAfterClientBoundary':{'n':len(late),'maxLagMicros':max(late,default=0)},'stages':values,'note':'Node path timing only; old ready is route ACK, after ready is prepared. No child or syscall timestamps yet.'}
(r/'node-stage-summary.json').write_text(json.dumps(out,indent=2)+'\n');print(json.dumps(out,indent=2))
