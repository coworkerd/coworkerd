import bisect,json,re,struct,sys,tarfile
from pathlib import Path
root=Path(sys.argv[1]);summary=[]
for side in ['baseline','candidate']:
 index=0
 with (root/(side+'-wire-frames.bin')).open('wb')as output,(root/(side+'-wire-frames.jsonl')).open('w')as meta,tarfile.open(root/(side+'-trace.tar'))as tar:
  for member in tar:
   assert member.isfile()and re.fullmatch(r'cow283-(stage|wire)-[0-9-]+\.bin',member.name)
   if '-wire-'not in member.name:continue
   raw=tar.extractfile(member).read();p=0;streams={1:[],2:[]};done={};last=0
   while p<len(raw):
    assert p+32<=len(raw);ns,kind,seq,n=struct.unpack_from('<4Q',raw,p);p+=32;assert ns>=last and kind in [1,2,3]and p+n<=len(raw);last=ns
    if kind==3:assert n==0 and seq not in done;done[seq]=ns
    else:streams[kind].append((ns,seq,raw[p:p+n]))
    p+=n
   for direction,chunks in streams.items():
    data=b''.join(x[2]for x in chunks);bounds=[];total=0
    for ns,seq,chunk in chunks:bounds.append((total,total+len(chunk),ns,seq));total+=len(chunk)
    starts=[x[0]for x in bounds];ends=[x[1]for x in bounds];off=0;local=0
    while off<len(data):
     assert off+8<=len(data);count=struct.unpack_from('<I',data,off)[0]+1;assert 1<=count<=512;table=((count+2)//2)*8;assert off+table<=len(data);length=table+8*sum(struct.unpack_from('<'+'I'*count,data,off+4));assert off+length<=len(data)
     selected=bounds[bisect.bisect_right(ends,off):bisect.bisect_left(starts,off+length)];assert selected;seqs=list(dict.fromkeys(x[3]for x in selected));frame=data[off:off+length]
     row=dict(index=index,connection=member.name.removesuffix('.bin'),direction='read'if direction==1 else'write',streamIndex=local,streamOffset=off,length=length,firstChunkNs=selected[0][2],lastChunkNs=selected[-1][2],ioSequences=seqs,descriptorInvocationIds=[v.decode()for v in re.findall(rb'"invocationId"\s*:\s*"([^"]+)"',frame)])
     if direction==2:row.update(writeCompletedInCapture=all(s in done for s in seqs),writeCompletionNs=max(done[s]for s in seqs)if all(s in done for s in seqs)else None)
     meta.write(json.dumps(row,separators=(',',':'))+'\n');output.write(frame);index+=1;local+=1;off+=length
    summary.append(dict(side=side,connection=member.name,direction=direction,frames=local,bytes=len(data)))
(root/'wire-stream-summary.json').write_text(json.dumps(summary,separators=(',',':'))+'\n');print(json.dumps({side:sum(x['frames']for x in summary if x['side']==side)for side in ['baseline','candidate']}))
