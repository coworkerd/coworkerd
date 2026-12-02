import collections,json,mmap,struct,sys
from pathlib import Path
p=Path(sys.argv[1]);integrity=json.loads(p.with_suffix('.integrity.json').read_text());assert not integrity['duplicateSamples']and not integrity['lostRecords'];rows=[];kinds=collections.Counter();metadata=collections.Counter()
with p.open('rb')as f:
 d=mmap.mmap(f.fileno(),0,access=mmap.ACCESS_READ);h=struct.unpack_from('<13Q',d);off,size=h[5:7];end=off+size;sampleType=struct.unpack_from('<Q',d,h[3]+24)[0]
 while off<end:
  typ,misc,n=struct.unpack_from('<IHH',d,off);assert n>=8 and off+n<=end
  if typ!=9:metadata[typ]+=1;off+=n;continue
  at=off+8;v={}
  for flag,name in [(16,'identifier'),(0,'ip'),(1,'pidtid'),(2,'time'),(3,'addr'),(6,'id'),(9,'stream_id'),(7,'cpu'),(8,'period')]:
   if sampleType&(1<<flag):v[name]=struct.unpack_from('<Q',d,at)[0];at+=8
  assert sampleType&(1<<10)and not sampleType&((1<<4)|(1<<5));length=struct.unpack_from('<I',d,at)[0];raw=d[at+4:at+4+length];kind=struct.unpack_from('<H',raw)[0];assert kind in[23,24];kinds[kind]+=1;nr=struct.unpack_from('<q',raw,8)[0];pid=v['pidtid']&0xffffffff;tid=v['pidtid']>>32;assert struct.unpack_from('<i',raw,4)[0]==tid
  args=struct.unpack_from('<6Q',raw,16)if kind==24 else(struct.unpack_from('<q',raw,16)[0],)
  rows.append((v['time'],off,pid,tid,v['cpu'],kind,nr,args));off+=n
assert {str(k):v for k,v in kinds.items()}==integrity['kinds'];rows.sort()
out=p.with_name('syscalls-direct.txt')
with out.open('w')as f:
 for ns,off,pid,tid,cpu,kind,nr,args in rows:
  name='sys_enter'if kind==24 else'sys_exit';a='('+', '.join(format(x,'x')for x in args)+')'if kind==24 else'= '+str(args[0]);f.write(f'target {pid}/{tid} [{cpu:03}] {ns//10**9}.{ns%10**9:09}: raw_syscalls:{name}: NR {nr} {a}\n')
result=dict(sampleType=sampleType,samples=len(rows),kinds=dict(kinds),metadataKinds=dict(metadata),semantics='Tracepoint payloads only. Event IDs verified by perf evlist: sys_enter config0x18; sys_exit config0x17. No IP symbol resolution. Every original sample retained and timestamp sorted; no deduplication. Original metadata records retained untouched in perf.data.')
p.with_name('syscalls-direct.json').write_text(json.dumps(result,indent=2)+'\n');p.with_name('syscalls-direct.stderr').write_text('');print(json.dumps(result))
