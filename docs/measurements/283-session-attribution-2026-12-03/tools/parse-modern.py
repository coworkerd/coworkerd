import collections,json,struct,sys
from pathlib import Path
root=Path(sys.argv[1]);readings=[json.loads(l) for l in (root/'readings.jsonl').read_text().splitlines()]
markers=[r for r in readings if r['stage']=='allocation-marker'];assert len(markers)==4, markers
path=root/markers[0]['file'];live={};stack_ids={};stacks=[];snapshots=[];counts=collections.Counter();selftests=0;overwrites=0
record=struct.Struct('<32Q')
with path.open('rb') as f:
 while True:
  b=f.read(record.size)
  if not b:break
  assert len(b)==record.size
  row=record.unpack(b);typ,pid,tid,ptr,size,allocated,base,depth=row[:8];counts[typ]+=1
  if typ==1 and ptr:
   stack=tuple((pc-base if base<=pc<base+(1<<29) else -pc) for pc in row[8:8+depth])
   sid=stack_ids.get(stack)
   if sid is None:sid=len(stacks);stack_ids[stack]=sid;stacks.append(stack)
   if ptr in live:overwrites+=1
   live[ptr]=(sid,size,allocated)
  elif typ==2:live.pop(ptr,None)
  elif typ==4:assert size==1 and allocated==1,'hooks must both install'
  elif typ==5:
   assert ptr in live and live[ptr][1]==12345,'allocator self-test not captured';selftests+=1
  elif typ==3:
   groups=collections.Counter(live.values());snapshots.append({'marker':ptr,'liveRequested':sum(x[1] for x in live.values()),'liveAllocated':sum(x[2] for x in live.values()),'liveObjects':len(live),'groups':[{'stack':s,'requested':n,'allocated':a,'count':c} for (s,n,a),c in groups.items()]})
assert selftests==1,selftests
assert [s['marker'] for s in snapshots]==[1,2,3,4]
assert overwrites==0,overwrites
low,high=snapshots[1:3];groups=collections.Counter()
for sign,snapshot in [(-1,low),(1,high)]:
 for g in snapshot['groups']:groups[(g['stack'],g['requested'],g['allocated'])]+=sign*g['count']
diff=sorted([{'stack':s,'requested':n,'allocated':a,'countDelta':c,'bytesDelta':n*c} for (s,n,a),c in groups.items() if c],key=lambda x:-x['bytesDelta'])
result={'eventCounts':dict(counts),'selftests':selftests,'overwrites':overwrites,'snapshots':snapshots,'stacks':stacks,'diff':diff,'requestedKiBPerWait':(high['liveRequested']-low['liveRequested'])/96/1024,'allocatedKiBPerWait':(high['liveAllocated']-low['liveAllocated'])/96/1024}
(root/'allocations.json').write_text(json.dumps(result)+'\n')
print(json.dumps({k:v for k,v in result.items() if k not in ['stacks','snapshots','diff']},indent=2));print('snapshots',[(s['marker'],s['liveObjects'],s['liveRequested']) for s in snapshots]);print('top differences',diff[:15])
