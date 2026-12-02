import collections,json,struct,sys
from pathlib import Path
root=Path(sys.argv[1])
rows=[json.loads(l) for l in (root/'readings.jsonl').read_text().splitlines()]
markers=[r for r in rows if r['stage']=='resident-marker']
assert [m['marker'] for m in markers]==[1,2,3,4]
result={}
for role in ['node','child']:
 names={m['files'][role] for m in markers};assert len(names)==1
 path=root/names.pop();raw=path.read_bytes();assert len(raw)%256==0
 live=set();snapshots=[];snapshot=None;selftests=0;counts=collections.Counter()
 for row in struct.iter_unpack('<32Q',raw):
  typ,pid,tid,ptr,size,value=row[:6];counts[typ]+=1
  if typ==1:
   assert ptr not in live;live.add(ptr)
  elif typ==2:
   assert ptr in live;live.remove(ptr)
  elif typ==5:
   assert ptr in live and size==65536;selftests+=1
  elif typ==3:
   assert snapshot is None;snapshot={'marker':ptr,'atStart':set(live),'blocks':{}}
  elif typ==6:
   assert snapshot and row[11]==snapshot['marker'] and row[10]==0
   assert ptr not in snapshot['blocks']
   assert value==bin(row[7]).count('1')
   snapshot['blocks'][ptr]={'base':row[6],'mask':row[7],'pageSize':row[8],'pages':row[9]}
  elif typ==7:
   assert snapshot and snapshot['marker']==ptr
   assert set(snapshot['blocks'])==snapshot['atStart']==live, 'concurrent tracked changes in snapshot'
   pages=set()
   for block in snapshot['blocks'].values():
    for i in range(block['pages']):
     if block['mask']&(1<<i):pages.add(block['base']+block['pageSize']*i)
   snapshot.pop('atStart');snapshot['count']=len(snapshot['blocks']);snapshot['residentUniquePages']=len(pages)
   snapshot['residentKiB']=len(pages)*4096/1024
   snapshots.append(snapshot);snapshot=None
 assert selftests==1 and snapshot is None and [s['marker'] for s in snapshots]==[1,2,3,4]
 result[role]={'events':counts,'selftests':selftests,'snapshots':snapshots,'blocksPerWait':(snapshots[2]['count']-snapshots[1]['count'])/96,'residentKiBPerWait':(snapshots[2]['residentKiB']-snapshots[1]['residentKiB'])/96}
summary=[r for r in rows if r['stage']=='summary'];assert len(summary)==1
result['measurementSummary']=summary[0]
(root/'residency.json').write_text(json.dumps(result,indent=2)+'\n')
print(root.name, {role:{k:v for k,v in result[role].items() if k!='snapshots'} for role in ['node','child']})
