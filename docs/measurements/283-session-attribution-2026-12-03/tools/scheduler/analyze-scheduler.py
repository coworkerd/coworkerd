import collections,json,re,sys
from pathlib import Path
r=Path(sys.argv[1]);windows=[json.loads(x)for x in(r/'windows.jsonl').read_text().splitlines()];windows=[x for x in windows if x['type']=='window-status'];out={}
linePattern=re.compile(r'^\s*(.*?)\s+(-?\d+)/(-?\d+)\s+\[(\d+)\]\s+(\d+)\.(\d+):\s+(\S+):\s+(.*)$')
def rows(path):
 for line in path.open():
  if not line.strip():continue
  m=linePattern.match(line);assert m,(str(path),line[:300]);comm,pid,tid,cpu,sec,ns,event,args=m.groups();yield dict(comm=comm.strip(),pid=int(pid),tid=int(tid),cpu=int(cpu),ns=int(sec)*10**9+int(ns.ljust(9,'0')),event=event,args=args)
def clip(intervals,a,b):return [(max(x,a),min(y,b))for x,y in intervals if x<b and y>a]
def duration(intervals):return sum(y-x for x,y in intervals)
def intersect(a,b):
 i=j=0;out=[]
 while i<len(a)and j<len(b):
  lo=max(a[i][0],b[j][0]);hi=min(a[i][1],b[j][1])
  if lo<hi:out.append((lo,hi))
  if a[i][1]<b[j][1]:i+=1
  else:j+=1
 return out
for w in windows:
 assert w['exit']==0;side=w['side'];d=r/f"trial-{w['round']}-{side}"/'scheduler';m=w['measured'];begin,end=map(int,m['windowNs']);targets=json.loads((d/'targets.json').read_text());mapping=json.loads((d/'host-map-after.json').read_text());copyNs=m['cpu']['processes']['worker']['busiest']['tid'];copy=next(x['tid']for x in mapping if x['pid']==targets['child'] and x['nspid'][-1]==copyNs);node=targets['node'];ids=[node,copy]
 for name in ['perf-0.stderr','perf-1.stderr','sched-script.stderr','syscalls-script.stderr']:
  assert not re.search(r'(lost\s+[1-9]|[1-9][0-9]*\s+(?:lost|LOST)|LOST\s+EVENT)',(d/name).read_text(),re.I),(side,name)
 events=list(rows(d/'sched.txt'));bycpu=collections.defaultdict(list);switches=[];wakes=[]
 for e in events:
  if e['event']=='sched:sched_switch':
   match=re.search(r'prev_pid=(\d+).*prev_state=(\S+) ==>.*next_pid=(\d+)',e['args']);assert match;e.update(prev=int(match[1]),state=match[2],next=int(match[3]));bycpu[e['cpu']].append(e);switches.append(e)
  elif e['event']=='sched:sched_wakeup':
   match=re.search(r'\bpid=(\d+)',e['args']);assert match;e['target']=int(match[1]);wakes.append(e)
 intervals=collections.defaultdict(list);cpuIntervals=collections.defaultdict(list);anomalies=[]
 for cpu,ev in bycpu.items():
  ev.sort(key=lambda e:e['ns']);
  if cpu<=5:assert ev[0]['ns']<begin and ev[-1]['ns']>end
  for a,b in zip(ev,ev[1:]):
   if a['next']!=b['prev']:
    anomalies.append(dict(cpu=cpu,before=a,after=b))
    raise AssertionError((side,'scheduler discontinuity anywhere in capture',cpu,a,b))
   if a['next']in ids:
    intervals[a['next']].append((a['ns'],b['ns']));cpuIntervals[a['next']].append((a['ns'],b['ns'],cpu))
 for tid in ids:
  intervals[tid].sort();assert all(a[1]<=b[0]for a,b in zip(intervals[tid],intervals[tid][1:]));intervals[tid]=clip(intervals[tid],begin,end)
 both=intersect(intervals[node],intervals[copy]);wall=end-begin;nodeTime=duration(intervals[node]);copyTime=duration(intervals[copy]);overlap=duration(both)
 result=dict(measuredCalls=m['n'],windowNs=[begin,end],nodeHostTid=node,copyHostTid=copy,copyNamespaceTid=copyNs,nodeOnCpuPercent=100*nodeTime/wall,copyOnCpuPercent=100*copyTime/wall,bothOnCpuPercent=100*overlap/wall,eitherOnCpuPercent=100*(nodeTime+copyTime-overlap)/wall,neitherOnCpuPercent=100*(wall-nodeTime-copyTime+overlap)/wall,nodeIntervals=len(intervals[node]),copyIntervals=len(intervals[copy]),switchEvents=len(switches),wakeEvents=len(wakes))
 (d/'outside-window-scheduler-anomalies.json').write_text(json.dumps(anomalies,indent=2)+'\n')
 result['outsideWindowSchedulerAnomalies']=len(anomalies)
 result['onCpuByCpuPercent']={str(tid):{str(cpu):100*sum(max(0,min(b,end)-max(a,begin))for a,b,c in cpuIntervals[tid]if c==cpu)/wall for cpu in sorted(bycpu)}for tid in ids}
 result['switchOutStates']={str(tid):dict(collections.Counter(e['state']for e in switches if e['prev']==tid and begin<=e['ns']<=end))for tid in ids}
 (d/'on-cpu-with-cpu.json').write_text(json.dumps({str(tid):[(max(a,begin),min(b,end),c)for a,b,c in cpuIntervals[tid]if a<end and b>begin]for tid in ids},separators=(',',':'))+'\n')
 (d/'on-cpu-intervals.json').write_text(json.dumps(dict(node=intervals[node],copy=intervals[copy],both=both),separators=(',',':'))+'\n');out[side]=result
(r/'scheduler-summary.json').write_text(json.dumps(out,indent=2)+'\n');print(json.dumps(out,indent=2))
