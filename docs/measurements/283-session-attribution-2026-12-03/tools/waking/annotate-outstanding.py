import bisect,collections,json,math,sys
from pathlib import Path
r=Path(sys.argv[1]);summary=json.loads((r/'scheduler-summary.json').read_text());out={}
def q(v):
 if not v:return None
 v=sorted(v);n=len(v);return dict(n=n,medianUs=v[math.ceil(n*.5)-1]/1000,p99Us=v[math.ceil(n*.99)-1]/1000,minUs=v[0]/1000,maxUs=v[-1]/1000)
for side,info in summary.items():
 d=next(r.glob('trial-*-'+side))/'scheduler';starts=[];ends=[];ids=set();measured=0
 for l in(r/(side+'-path-time.log')).open():
  if '[path-time] 'not in l:continue
  x=json.loads(l.split('[path-time] ',1)[1]);
  if x['kind']!='ingress':continue
  st={s['stage']:s['elapsedMicros']for s in x['stages']};assert 'received'in st and'response-end'in st;identity=x['invocationId'];assert identity not in ids;ids.add(identity);base=x['startedMonotonicMicros']*1000;a=base+st['received']*1000;b=base+st['response-end']*1000;assert a<=b;starts.append(a);ends.append(b);measured+=info['windowNs'][0]<=a<=info['windowNs'][1]
 assert measured==info['measuredCalls'];starts.sort();ends.sort();rows=[]
 for l in(d/'waking-intervals.jsonl').open():
  x=json.loads(l);t=x['sleepStartNs'];x['outstandingApplicationCalls']=bisect.bisect_right(starts,t)-bisect.bisect_right(ends,t);assert x['outstandingApplicationCalls']>=0;rows.append(x)
 (d/'waking-outstanding-full.jsonl').write_text(''.join(json.dumps(x,separators=(',',':'))+'\n'for x in rows));roles={}
 for role in['node','copy']:
  rs=[x for x in rows if x['role']==role and x['outstandingApplicationCalls']>0];o=dict(sleepsWithOutstanding=len(rs),sleepsWithoutOutstanding=sum(x['role']==role and x['outstandingApplicationCalls']==0 for x in rows),blockedIn=dict(collections.Counter(x['blockedSyscall']['name']if x['blockedSyscall']else'unknown'for x in rs)),wakingMultiplicity=dict(collections.Counter(len(x['waking'])for x in rs)),peerInitiations=sum(x.get('peerInitiator',False)for x in rs),callsOutstanding=dict(collections.Counter(x['outstandingApplicationCalls']for x in rs)))
  for field in['sleepNs','wakingToActivationNs','activationToRunNs','wakingToRunNs','peerWriteEnterToRunNs','peerWriteExitToRunNs']:o[field]=q([x[field]for x in rs if field in x])
  roles[role]=o
 out[side]=dict(ingressLedgerCalls=len(ids),measuredCalls=measured,roles=roles)
(r/'outstanding-waking-summary.json').write_text(json.dumps(out,indent=2)+'\n');print(json.dumps(out,indent=2))
