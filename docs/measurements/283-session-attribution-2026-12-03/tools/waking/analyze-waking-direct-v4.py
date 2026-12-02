import bisect,collections,json,math,re,sys
from pathlib import Path
r=Path(sys.argv[1]);summary=json.loads((r/'scheduler-summary.json').read_text());pat=re.compile(r'^\s*(.*?)\s+(-?\d+)/(-?\d+)\s+\[(\d+)\]\s+(\d+)\.(\d+):\s+(\S+):\s+(.*)$')
def events(path):
 for line in path.open():
  if not line.strip():continue
  m=pat.match(line);assert m,line[:200];comm,pid,tid,cpu,sec,ns,event,args=m.groups();yield dict(comm=comm.strip(),pid=int(pid),tid=int(tid),cpu=int(cpu),ns=int(sec)*10**9+int(ns.ljust(9,'0')),event=event,args=args)
def q(v):
 if not v:return None
 v=sorted(v);n=len(v);return dict(n=n,medianUs=v[math.ceil(n*.5)-1]/1000,p99Us=v[math.ceil(n*.99)-1]/1000,minUs=v[0]/1000,maxUs=v[-1]/1000)
names={22:'epoll_pwait',63:'read',64:'write',65:'readv',66:'writev',73:'ppoll',98:'futex',206:'sendto',207:'recvfrom',211:'sendmsg',212:'recvmsg',29:'ioctl',260:'wait4'};out={}
for side,info in summary.items():
 d=next(r.glob('trial-*-'+side))/'scheduler';node,copy=info['nodeHostTid'],info['copyHostTid'];begin,end=info['windowNs'];active={};calls=collections.defaultdict(list);boundaryExits=collections.Counter();pairedCount=0;seenEnter=set()
 for e in events(d/'syscalls-direct.txt'):
  tid=e['tid']
  if e['event']=='raw_syscalls:sys_enter':
   m=re.fullmatch(r'NR (-?\d+) \((.*)\)',e['args']);assert m,e;nr=int(m[1]);seenEnter.add(tid);assert tid not in active,(side,tid,'nested syscall');active[tid]=dict(enterNs=e['ns'],nr=nr,name=names.get(nr,str(nr)),args=m[2])
  else:
   assert e['event']=='raw_syscalls:sys_exit';m=re.fullmatch(r'NR (-?\d+) = (-?\d+)',e['args']);assert m,e
   if tid not in active:
    assert tid not in seenEnter and not boundaryExits[tid],('unpaired exit after a recorded syscall',e)
    boundaryExits[tid]+=1;continue
   pairedCount+=1;c=active.pop(tid);assert c['nr']==int(m[1]);c.update(exitNs=e['ns'],result=int(m[2]));
   if c['enterNs']<=end and c['exitNs']>=begin-1000000:calls[tid].append(c)
 (d/'syscall-pairing.json').write_text(json.dumps(dict(paired=pairedCount,boundaryExits=dict(boundaryExits),captureEndOpenSyscalls=active),indent=2)+'\n')
 starts={tid:[x['enterNs']for x in cs]for tid,cs in calls.items()}
 def syscall(tid,ns):
  i=bisect.bisect_right(starts.get(tid,[]),ns)-1
  if i>=0 and calls[tid][i]['exitNs']>=ns:return calls[tid][i]
  return None
 sleeps={};rows=[];pendingWaking={};wakes={name:collections.defaultdict(list)for name in ['sched:sched_waking','sched:sched_wakeup']}
 for e in events(d/'sched.txt'):
  if e['event']in wakes:
   m=re.search(r'\bpid=(\d+)',e['args']);target=int(m[1])
   if target in[node,copy]:
    record=dict(ns=e['ns'],contextTid=e['tid'],contextPid=e['pid'],contextComm=e['comm'],targetCpu=int(re.search(r'target_cpu=(\d+)',e['args'])[1]),syscall=syscall(e['tid'],e['ns']))
    if e['event']=='sched:sched_waking':
     assert target not in pendingWaking,('unpaired waking',target,pendingWaking.get(target),record)
     pendingWaking[target]=record
    else:
     record['initiatingWaking']=pendingWaking.pop(target,None)
     assert record['initiatingWaking']is not None or e['ns']<begin,('activation without initiating waking',record)
    wakes[e['event']][target].append(record)
  if e['event']!='sched:sched_switch':continue
  m=re.search(r'prev_pid=(\d+).*prev_state=(\S+) ==>.*next_pid=(\d+)',e['args']);prev,state,nxt=int(m[1]),m[2],int(m[3]);ns=e['ns']
  if prev in[node,copy]and not state.startswith('R'):sleeps[prev]=dict(tid=prev,role='node'if prev==node else'copy',sleepStartNs=ns,state=state,blockedSyscall=syscall(prev,ns))
  if nxt in sleeps:
   row=sleeps.pop(nxt);row['runNs']=ns
   if not begin<=row['sleepStartNs']<ns<=end:continue
   row['activation']=[x for x in wakes['sched:sched_wakeup'][nxt]if row['sleepStartNs']<=x['ns']<=ns];row['waking']=[x['initiatingWaking']for x in row['activation']if x['initiatingWaking']is not None];row['preSleepWaking']=sum(x['ns']<row['sleepStartNs']for x in row['waking']);row['sleepNs']=ns-row['sleepStartNs']
   if len(row['waking'])==len(row['activation'])==1:
    w=row['waking'][0];a=row['activation'][0];assert w['ns']<=a['ns']<=ns;row.update(wakingToActivationNs=a['ns']-w['ns'],activationToRunNs=ns-a['ns'],wakingToRunNs=ns-w['ns']);peer=copy if nxt==node else node;row['peerInitiator']=w['contextTid']==peer;c=w['syscall']
    if row['peerInitiator']and c and c['nr']in[64,66,206,211]and c['result']>0:row.update(peerWriteEnterToRunNs=ns-c['enterNs'],peerWriteExitToRunNs=ns-c['exitNs'])
   rows.append(row)
 (d/'waking-intervals.jsonl').write_text(''.join(json.dumps(x,separators=(',',':'))+'\n'for x in rows));per={}
 for role in['node','copy']:
  rs=[x for x in rows if x['role']==role];per[role]=dict(n=len(rs),blockedIn=dict(collections.Counter(x['blockedSyscall']['name']if x['blockedSyscall']else'unknown'for x in rs)),wakingMultiplicity=dict(collections.Counter(len(x['waking'])for x in rs)),activationMultiplicity=dict(collections.Counter(len(x['activation'])for x in rs)),initiators=dict(collections.Counter(str(w['contextTid'])+':'+w['contextComm']for x in rs for w in x['waking'])),peerInitiations=sum(x.get('peerInitiator',False)for x in rs))
  for field in['sleepNs','wakingToActivationNs','activationToRunNs','wakingToRunNs','peerWriteEnterToRunNs','peerWriteExitToRunNs']:per[role][field]=q([x[field]for x in rs if field in x])
 out[side]=per
(r/'waking-summary.json').write_text(json.dumps(out,indent=2)+'\n');print(json.dumps(out,indent=2))
