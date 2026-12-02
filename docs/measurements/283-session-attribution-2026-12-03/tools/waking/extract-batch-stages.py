import pathlib,tarfile,re,struct,sys
root=pathlib.Path(sys.argv[1])
for side in ['baseline','candidate']:
 out=root/(side+'-stage-records');out.mkdir()
 with tarfile.open(root/(side+'-trace.tar')) as tar:
  for member in tar:
   assert member.isfile() and re.fullmatch(r'cow283-(stage|wire)-[0-9-]+\.bin',member.name),member.name
   if '-stage-'not in member.name:continue
   f=tar.extractfile(member);head=f.read(4096);magic,count,overflow,pid,tid,capacity=struct.unpack_from('<6Q',head);assert magic==0x28357001 and overflow==0 and count<=capacity
   data=f.read(count*128);assert len(data)==count*128;(out/member.name).write_bytes(head+data)
