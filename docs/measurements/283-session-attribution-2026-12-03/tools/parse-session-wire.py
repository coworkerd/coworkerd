"""Recover Cap'n Proto frames without interpreting RPC payloads or changing segmentation."""
import collections,json,struct,sys
from pathlib import Path
root=Path(sys.argv[1]);out=root/'decoded-wire';out.mkdir(exist_ok=False)
summary=[]
for path in sorted(root.glob('cow283-wire-*.bin')):
 streams={1:[],2:[]};done={};last=0
 with path.open('rb') as f:
  while True:
   header=f.read(32)
   if not header:break
   assert len(header)==32,(path,'partial record header')
   ns,kind,seq,size=struct.unpack('<4Q',header);assert ns>=last;last=ns
   assert kind in (1,2,3) and size<64*1024*1024
   data=f.read(size);assert len(data)==size,(path,'partial record body')
   if kind==3:
    assert size==0 and seq not in done;done[seq]=ns
   else:streams[kind].append({'ns':ns,'seq':seq,'data':data})
 for direction,chunks in streams.items():
  data=b''.join(x['data'] for x in chunks);offsets=[];n=0
  for x in chunks:offsets.append((n,n+len(x['data']),x));n+=len(x['data'])
  p=0;frames=[];directory=out/(path.stem+('-child-read' if direction==1 else '-child-write'));directory.mkdir()
  while p<len(data):
   assert len(data)-p>=8,(path,direction,'partial segment table',p,len(data))
   count=struct.unpack_from('<I',data,p)[0]+1;assert 1<=count<=512,(path,p,count)
   table=((count+2)//2)*8;assert p+table<=len(data)
   words=sum(struct.unpack_from('<'+'I'*count,data,p+4));length=table+8*words;assert p+length<=len(data),(path,direction,'partial frame',p,length,len(data))
   selected=[x for lo,hi,x in offsets if hi>p and lo<p+length];assert selected
   frame={'index':len(frames),'offset':p,'length':length,'firstChunkNs':selected[0]['ns'],'lastChunkNs':selected[-1]['ns'],'ioSequences':list(dict.fromkeys(x['seq'] for x in selected))}
   if direction==2:
    frame['writeCompletedInCapture']=all(seq in done for seq in frame['ioSequences'])
    frame['writeCompletionNs']=max(done[seq] for seq in frame['ioSequences']) if frame['writeCompletedInCapture'] else None
   (directory/('%05d.bin'%len(frames))).write_bytes(data[p:p+length]);frames.append(frame);p+=length
  (directory/'stream.bin').write_bytes(data)
  (directory/'frames.json').write_text(json.dumps(frames,indent=2)+'\n')
  summary.append({'source':path.name,'direction':'child-read' if direction==1 else 'child-write','frames':len(frames),'bytes':len(data),'chunks':len(chunks)})
(out/'summary.json').write_text(json.dumps(summary,indent=2)+'\n');print(json.dumps(summary,indent=2))
