import bisect,collections,json,math,re,sys
from pathlib import Path
r=Path(sys.argv[1]);summary=json.loads((r/'scheduler-summary.json').read_text());out={}
def q(v):
 if not v:return None
 v=sorted(v);return dict(n=len(v),median=v[math.ceil(len(v)*.5)-1],p99=v[math.ceil(len(v)*.99)-1],min=v[0],max=v[-1])
for side,info in summary.items():
 d=next(r.glob('trial-*-'+side))/'scheduler';copy=info['copyHostTid'];begin,end=info['windowNs'];episodes=[];active=None;previousSleep=None
 for line in (d/'sched.txt').open():
  if 'sched:sched_switch:'not in line:continue
  m=re.search(r'(\d+)\.(\d+):\s+sched:sched_switch:.*prev_pid=(\d+).*prev_state=(\S+) ==>.*next_pid=(\d+)',line);assert m,line
  sec,ns,prev,state,nxt=m.groups();ns=int(sec)*10**9+int(ns.ljust(9,'0'));prev,nxt=int(prev),int(nxt)
  if nxt==copy and active is None:active=dict(startNs=ns,previousSleepNs=previousSleep,preemptions=0)
  if prev==copy:
   if state.startswith('R'):
    if active is not None:active['preemptions']+=1
   else:
    if active is not None:active.update(endNs=ns,sleepState=state);episodes.append(active);active=None
    previousSleep=ns
 starts=[x['startNs']for x in episodes];assert all(a['endNs']<=b['startNs']for a,b in zip(episodes,episodes[1:]));outside=collections.Counter()
 for e in episodes:e.update(http=[],headers=[],writes=[])
 for line in(r/(side+'-call-wire-correlations.jsonl')).open():
  x=json.loads(line)
  for field,key in [('httpDecodedNs','http'),('headersOfferedNs','headers'),('headerWriteNs','writes')]:
   ns=x[field];i=bisect.bisect_right(starts,ns)-1
   if i<0 or ns>episodes[i]['endNs']:
    assert not begin<=ns<=end,(side,key,'unassigned measured event',x)
    outside[key]+=1;continue
   episodes[i][key].append(dict(ns=ns,invocationId=x['invocationId'],connection=x['connection'],ioSequences=x['ioSequences']))
 for e in episodes:
  for key in ['http','headers','writes']:e[key].sort(key=lambda x:x['ns'])
  e['completeInMeasurement']=begin<=e['startNs']<e['endNs']<=end and e['previousSleepNs']is not None
  e['allRepliesAfterLastHttpDecode']=bool(e['http']and e['writes'])and min(x['ns']for x in e['writes'])>=max(x['ns']for x in e['http'])
  e['distinctHeaderWriteSubmissions']=len({(x['connection'],tuple(x['ioSequences']))for x in e['writes']})
 selected=[e for e in episodes if e['startNs']<end and e['endNs']>begin];complete=[e for e in selected if e['completeInMeasurement']];both=[e for e in complete if e['http']and e['writes']]
 (d/'copy-wake-batches.jsonl').write_text(''.join(json.dumps(e,separators=(',',':'))+'\n'for e in selected))
 # Full ingress interval ledger, including warm calls crossing the measured boundary.
 ingress=[];ends=[];ids=set()
 for line in(r/(side+'-path-time.log')).open():
  if '[path-time] 'not in line:continue
  x=json.loads(line.split('[path-time] ',1)[1]);st={s['stage']:s['elapsedMicros']for s in x['stages']}
  if 'received'not in st or 'response-end'not in st:continue
  assert x['invocationId']not in ids;ids.add(x['invocationId']);base=x['startedMonotonicMicros']*1000;a=base+st['received']*1000;b=base+st['response-end']*1000;assert a<=b;ingress.append(a);ends.append(b)
 ingress.sort();ends.sort();assert ingress
 waking=[json.loads(l)for l in(d/'waking-scheduler-only.jsonl').open()]
 for x in waking:
  t=x['sleepStartNs'];x['outstandingApplicationCalls']=bisect.bisect_right(ingress,t)-bisect.bisect_right(ends,t);assert x['outstandingApplicationCalls']>=0
 (d/'waking-with-outstanding.jsonl').write_text(''.join(json.dumps(x,separators=(',',':'))+'\n'for x in waking))
 out[side]=dict(completeEpisodes=len(complete),boundaryEpisodes=len(selected)-len(complete),callsPerWake=q([len(x['http'])for x in complete]),repliesPerWake=q([len(x['writes'])for x in complete]),episodesWithCallsAndReplies=len(both),allRepliesAfterLastDecode=sum(x['allRepliesAfterLastHttpDecode']for x in both),outsideEpisodeAssignments=dict(outside),ingressLedgerCalls=len(ids),outstandingAtSleep={role:q([x['outstandingApplicationCalls']for x in waking if x['role']==role])for role in ['node','copy']})
(r/'wake-batch-summary.json').write_text(json.dumps(out,indent=2)+'\n');print(json.dumps(out,indent=2))
