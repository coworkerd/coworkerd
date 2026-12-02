import collections,hashlib,json,struct,sys
from pathlib import Path
r=Path(sys.argv[1]);inputs=json.loads((r/'inputs.json').read_text());summary={}
for side in ['baseline','candidate']:
 p=r/side;success=json.loads((p/'success.json').read_text());assert success['guardsPassed']
 records=json.loads((p/'records.json').read_text());handlers=json.loads((p/'handlers.json').read_text());counts=collections.Counter(x['id'] for x in handlers)
 stages=collections.defaultdict(list);rings=[]
 for f in (p/'wire-and-stages').glob('cow283-stage-*.bin'):
  with f.open('rb') as stream:
   magic,n,overflow,pid,tid,capacity=struct.unpack('<6Q',stream.read(48));assert magic==0x28357001 and overflow==0 and n<=capacity
   stream.seek(4096)
   for seq in range(n):
    ns,cpu,index,kind,length,identity=struct.unpack('<QQQII96s',stream.read(128));assert index==seq and length<96
    stages[identity[:length].decode()].append({'kind':kind,'ns':ns,'pid':pid,'tid':tid})
   rings.append({'file':f.name,'n':n,'overflow':overflow})
 calls=[]
 for row in records:
  for phase in ['before','after']:
   s=row[phase];assert s['server']['binarySha256']==inputs[side]['binarySha256']['coworkerd']
   child=[x for x in s['processes']['entries'] if x['processClass']=='ordinary'];assert len(child)==1 and child[0]['binarySha256']==inputs['testKernelSha256']
  prior={x['invocationId'] for x in row['before']['executions']};new=[x for x in row['after']['executions'] if x['invocationId']not in prior];assert len(new)==1
  native=new[0];events=stages[native['invocationId']];assert sum(x['kind']==1 for x in events)==len(native['openAttempts']);js=[x for x in events if x['kind']==5]
  if row['result']['status']==503:
   assert counts[row['id']]==0 and len(js)==0
   assert native['dispatched']==False and native['openAttempts'][0]['outcome']=='refused'
  else:
   assert row['result']['status']==200 and counts[row['id']]==1 and len(js)==1
  calls.append({'clientId':row['id'],'invocationId':native['invocationId'],'status':row['result']['status'],'handlerEntries':counts[row['id']],'jsStageEntries':len(js),'nativeAttempts':native['openAttempts']})
 summary[side]={'calls':calls,'rings':rings,'allPassed':True}
(r/'correctness-validation.json').write_text(json.dumps(summary,indent=2)+'\n');print(json.dumps(summary,indent=2))
