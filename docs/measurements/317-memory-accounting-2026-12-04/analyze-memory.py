import json,re,sys,collections,gzip
from pathlib import Path
p=Path(sys.argv[1]);out=Path(sys.argv[2])
lines=gzip.open(p,'rt') if p.suffix=='.gz' else p.open()
events=[]
for i,line in enumerate(lines,1):
 if line.startswith(('[memory317]','[stream317]')):
  d=dict(re.findall(r'(\w+)=([^\s]+)',line));d['kind']='memory' if line.startswith('[memory') else 'stream';d['sourceLine']=i
  for k in list(d):
   if k not in ['isolate','context','object','phase','kind']:d[k]=int(d[k])
  events.append(d)
events.sort(key=lambda x:(x['ns'],x['sourceLine']))
byiso=collections.defaultdict(list)
for e in events:
 if e['kind']=='memory':byiso[e['isolate']].append(e)
contexts={};refusals=[];unmapped=[]
for e in events:
 if e['kind']=='stream':
  ctx=e['context'];s=contexts.setdefault(ctx,{'isolate':None,'pendingChunks':0,'pendingBytes':0,'collectedChunks':0,'collectedBytes':0,'queueChunks':0})
  if e['isolate']!='(nil)':s['isolate']=e['isolate']
  if e['phase']=='drain-start':s.update(collectedChunks=0,collectedBytes=0,queueChunks=e['queued'],lastDrain=e['ns'])
  elif e['phase']=='drain-collected':s.update(collectedChunks=e['chunks'],collectedBytes=e['bytes'],queueChunks=e['queued'])
  elif e['phase']=='write-start':s.update(pendingChunks=e['chunks'],pendingBytes=e['bytes'],collectedChunks=0,collectedBytes=0)
  elif e['phase']=='write-end':s.update(pendingChunks=0,pendingBytes=0)
 elif e['phase']=='allocator-refused':
  related=[x for x in byiso[e['isolate']] if x['ns']>=e['ns']]
  gc=next((x for x in related if x['phase']=='gc-start'),None)
  post=next((x for x in related if x['phase']=='observe-after-gc'),None)
  retry=next((x for x in related if x['phase']=='allocator-reserved-after-refusal'),None)
  assert gc and post and retry and e['ns']<=gc['ns']<=post['ns']<=retry['ns']
  assert post['gc']==retry['gc']==e['gc']+1 and retry['rejects']==e['rejects']
  assert e['cause']==0 and gc['cause']==post['cause']==retry['cause']==2
  assert retry['cachedHeap']+retry['owned']<=retry['maximum']
  active=[dict(context=k,**s) for k,s in contexts.items() if s['isolate']==e['isolate'] and (s['pendingChunks'] or s['collectedChunks'] or s['queueChunks'])]
  refusals.append({'refusal':e,'gcStart':gc,'postGc':post,'retry':retry,'gcDelayUs':(gc['ns']-e['ns'])/1000,'retryDelayUs':(retry['ns']-e['ns'])/1000,'activeStreamContexts':active,'pendingWriteChunks':sum(s['pendingChunks'] for s in active),'pendingWriteBytes':sum(s['pendingBytes'] for s in active),'collectedChunks':sum(s['collectedChunks'] for s in active),'queuedChunksAtLastDrainSnapshot':sum(s['queueChunks'] for s in active)})
assert refusals
result={'memoryEvents':sum(e['kind']=='memory' for e in events),'streamEvents':sum(e['kind']=='stream' for e in events),'refusalCount':len(refusals),'allRefusalsCollectedAndRetryReservedWithMemoryCause':True,'refusals':refusals,'limitations':['stream queue counts are snapshots at drain transitions; pending write spans are tracked separately','owned allocator bytes can decrease on background sweeping between separate atomic samples; no exact byte equality between V8 and allocator counters assumed','post-major-GC heapUsed is heap occupancy after collection, not RSS; external ledger is reported separately','no throughput inference from diagnostic logging']}
out.write_text(json.dumps(result,indent=2)+'\n')
print(json.dumps({'refusals':len(refusals),'gcTypes':sorted(set(x['gcStart']['requested'] for x in refusals)),'pendingWriteChunks':[x['pendingWriteChunks'] for x in refusals],'queuedSnapshots':[x['queuedChunksAtLastDrainSnapshot'] for x in refusals],'collectedChunks':[x['collectedChunks'] for x in refusals],'postGcHeapRange':[min(x['postGc']['heapUsed'] for x in refusals),max(x['postGc']['heapUsed'] for x in refusals)],'gcStartExternalRange':[min(x['gcStart']['v8External'] for x in refusals),max(x['gcStart']['v8External'] for x in refusals)]},indent=2))
