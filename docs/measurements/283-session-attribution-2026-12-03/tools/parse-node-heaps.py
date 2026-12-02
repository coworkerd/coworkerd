import collections,json,re,sys
from pathlib import Path
root=Path(sys.argv[1])
for directory in root.glob('node-heap-*-1'):
 rows=[json.loads(l) for l in (directory/'readings.jsonl').read_text().splitlines()]
 summary=[r for r in rows if r['stage']=='summary'];assert len(summary)==1
 snapshots=summary[0]['heap']['snapshots']
 def parse(snapshot):
  file=snapshot['files']['daemon']['file'];text=(directory/file).read_text()
  maps=[l.split() for l in text.splitlines() if l.endswith('/opt/coworkerd/bin/coworkerd')]
  base=int(maps[0][0].split('-')[0],16)-int(maps[0][2],16)
  result={};total=0
  for line in text.splitlines():
   m=re.match(r'\s*(\d+):\s*(\d+)\s+\[.*\]\s+@\s+(.*)',line)
   if not m:continue
   count,bytes=int(m[1]),int(m[2]);pcs=[int(x,16) for x in m[3].split()]
   stack=tuple(pc-base if base<=pc<base+(1<<28) else -pc for pc in pcs)
   assert stack not in result
   result[stack]=(count,bytes);total+=bytes
  assert total==snapshot['files']['daemon']['liveBytes'],(total,snapshot)
  return result
 low=parse(snapshots[1]);high=parse(snapshots[2]);stacks=sorted(set(low)|set(high));diff=[]
 for i,stack in enumerate(stacks):
  a=low.get(stack,(0,0));b=high.get(stack,(0,0))
  if b!=a:diff.append({'stack':i,'countDelta':b[0]-a[0],'bytesDelta':b[1]-a[1]})
 diff.sort(key=lambda x:-x['bytesDelta'])
 result={'stacks':stacks,'diff':diff,'requestedKiBPerWait':sum(g['bytesDelta'] for g in diff)/96/1024}
 (directory/'allocations.json').write_text(json.dumps(result)+'\n')
 print(directory.name,result['requestedKiBPerWait'],diff[:4])
