import json,re,hashlib
from pathlib import Path
r=Path(__file__).parent;o=r/'scheduler-overlap-4';summary=json.loads((o/'scheduler-summary.json').read_text());selection=[]
for side,s in summary.items():
 d=next(o.glob('trial-*-'+side))/'scheduler';node,copy=s['nodeHostTid'],s['copyHostTid'];kept=[]
 for no,line in enumerate((d/'sched.txt').open(),1):
  if 'sched:sched_switch:'in line:
   m=re.search(r'prev_pid=(\d+).*next_pid=(\d+)',line);assert m
   if int(m[1])in[node,copy]or int(m[2])in[node,copy]:kept.append({'sourceLine':no,'line':line.rstrip()})
 (d/'selected-target-switches.jsonl').write_text(''.join(json.dumps(x,separators=(',',':'))+'\n'for x in kept))
 # Independently reconstruct only selected target transitions, without full per-CPU intermediate events.
 active={};intervals={node:[],copy:[]};begin,end=s['windowNs']
 for row in kept:
  m=re.search(r'\[(\d+)\]\s+(\d+)\.(\d+):.*prev_pid=(\d+).*next_pid=(\d+)',row['line']);assert m
  cpu,sec,ns,prev,nxt=map(int,m.groups());at=sec*10**9+ns
  if prev in intervals:
   if prev in active:
    start,wasCpu=active.pop(prev);assert wasCpu==cpu
    if start<end and at>begin:intervals[prev].append([max(start,begin),min(at,end)])
   else:assert at<begin
  if nxt in intervals:
   assert nxt not in active;active[nxt]=(at,cpu)
 for tid,(at,cpu)in active.items():assert at>end
 expected=json.loads((d/'on-cpu-intervals.json').read_text());assert intervals[node]==expected['node'] and intervals[copy]==expected['copy']
 selection.append(dict(side=side,source=str((d/'sched.txt').relative_to(r)),sourceSha256=hashlib.sha256((d/'sched.txt').read_bytes()).hexdigest(),selected=str((d/'selected-target-switches.jsonl').relative_to(r)),selectedEvents=len(kept),independentIntervalsMatch=True,selection='All switch events involving node main or measured copy, entire capture, original line numbers; no deduplication'))
(o/'publication-selection.json').write_text(json.dumps(selection,indent=2)+'\n');print(json.dumps(selection,indent=2))
