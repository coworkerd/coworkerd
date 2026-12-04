import collections,json,mmap,struct,sys
from pathlib import Path
p=Path(sys.argv[1]);seen={};duplicates=[];switches=collections.defaultdict(list);kinds=collections.Counter();lost=[]
with p.open('rb')as f:
 d=mmap.mmap(f.fileno(),0,access=mmap.ACCESS_READ);h=struct.unpack_from('<13Q',d);off,size=h[5:7];end=off+size;sampleType=struct.unpack_from('<Q',d,h[3]+24)[0]
 while off<end:
  typ,misc,n=struct.unpack_from('<IHH',d,off);assert n>=8 and off+n<=end
  if typ in [2,13]:lost.append({'offset':off,'type':typ,'hex':d[off:off+n].hex()})
  if typ==9:
   at=off+8;values={}
   for flag,name in [(16,'identifier'),(0,'ip'),(1,'pidtid'),(2,'time'),(3,'addr'),(6,'id'),(9,'stream_id'),(7,'cpu'),(8,'period')]:
    if sampleType&(1<<flag):values[name]=struct.unpack_from('<Q',d,at)[0];at+=8
   assert sampleType&(1<<10) and not sampleType&((1<<4)|(1<<5))
   ident=values.get('identifier',values.get('id'));ns=values['time'];cpu=values['cpu'];rawlen=struct.unpack_from('<I',d,at)[0];raw=d[at+4:at+4+rawlen];kind=struct.unpack_from('<H',raw)[0];kinds[kind]+=1;key=(ident,ns,raw)
   if key in seen:duplicates.append({'first':seen[key],'duplicate':off,'ns':ns,'cpu':cpu,'kind':kind})
   else:seen[key]=off
   if kind==201:
    prev=struct.unpack_from('<i',raw,24)[0];nxt=struct.unpack_from('<i',raw,56)[0];switches[cpu].append((ns,prev,nxt,off))
  off+=n
 discontinuities=[]
 for cpu,rows in switches.items():
  rows.sort()
  for a,b in zip(rows,rows[1:]):
   if a[2]!=b[1]:discontinuities.append({'cpu':cpu,'before':a,'after':b})
result={'sampleType':sampleType,'file':str(p),'kinds':dict(kinds),'duplicateSamples':duplicates,'lostRecords':lost,'schedulerDiscontinuities':discontinuities};p.with_suffix('.integrity.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps({'file':str(p),'kinds':dict(kinds),'duplicateSamples':len(duplicates),'lostRecords':len(lost),'schedulerDiscontinuities':len(discontinuities)}))
