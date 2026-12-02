import collections,json,math
from pathlib import Path
import sys
root=Path(sys.argv[1]);stage=root/'full-stages-2';wire=root/'session-messages-1'
out={}
for side in ['baseline','candidate']:
 timeline=[json.loads(l) for l in (stage/(side+'-copy-timeline.jsonl')).read_text().splitlines()]
 assert all('error'not in row for row in timeline)
 peaks=collections.defaultdict(int);history=[];old=None
 for row in timeline:
  assert len(row['ordinary'])==1
  p=row['ordinary'][0];life=p['lifecycle'];owners=life['copyOwners']
  sig=[(x['instance'],x['cpuPermille'])for x in owners]
  for instance,cpu in sig:peaks[instance]=max(peaks[instance],cpu)
  if sig!=old:history.append({'hostUnixMs':row['finishedHostMs'],'dispatched':p['dispatchedCount'],'owners':sig});old=sig
 calls=[json.loads(l) for l in (stage/(side+'-correlated-stages.jsonl')).read_text().splitlines()]
 values=sorted(x['child']['2']['cpuNs']-x['child']['1']['cpuNs'] for x in calls);assert min(values)>=0
 out[side]={'lifecycleSamples':len(timeline),'peakSampledCpuPermille':dict(peaks),'history':history,'openThreadCpu':{'medianMicros':values[math.ceil(len(values)*.5)-1]/1000,'p99Micros':values[math.ceil(len(values)*.99)-1]/1000,'meanMicros':sum(values)/len(values)/1000}}
root.joinpath('stage-findings.json').write_text(json.dumps(out,indent=2)+'\n')
selected={}
for side in ['baseline','candidate']:
 candidates=[]
 for directory in (wire/(side+'-stage-records/decoded-wire')).glob('*-child-read'):
  frames=json.loads((directory/'envelopes.json').read_text())
  starts=[f for f in frames if f['descriptorInvocationIds']==['node-1.1-invocation-2']]
  if starts:candidates.append((directory,frames,starts))
 assert len(candidates)==1;directory,reads,starts=candidates[0];assert len(starts)==1;start=starts[0]
 writes=json.loads((directory.with_name(directory.name.replace('-child-read','-child-write'))/'envelopes.json').read_text())
 if side=='baseline':chosenReads=reads;chosenWrites=writes
 else:
  nextOpen=next(f for f in reads if f['descriptorInvocationIds']==['node-1.1-invocation-3'])
  chosenReads=[f for f in reads if start['index']<=f['index']<nextOpen['index']]
  chosenWrites=[f for f in writes if start['lastChunkNs']<=f['lastChunkNs']<nextOpen['lastChunkNs']]
 def calls(rows,interface,method):return [f for f in rows if f['envelope'].get('call',{}).get('interfaceId')==str(interface) and f['envelope']['call'].get('methodId',0)==method]
 getHttp=calls(chosenReads,0xf20697475ec1752d,0);http=calls(chosenReads,0x92963bfdad2beb6a,1);assert len(getHttp)==len(http)==1
 reply=calls(chosenWrites,0xea3256705c0b63ba,0);end=calls(chosenWrites,0xd2e7d8a0dc0a9766,1);assert len(reply)==len(end)==1
 if side=='baseline':
  assert getHttp[0]['envelope']['call']['target']['promisedAnswer']['questionId']==start['envelope']['call']['questionId']
  body=calls(chosenWrites,0xd2e7d8a0dc0a9766,0);assert len(body)==1
  assert http[0]['lastChunkNs']<min(f['firstChunkNs'] for f in chosenWrites)
 else:
  assert 'importedCap'in getHttp[0]['envelope']['call']['target']
  prepared=[f for f in chosenWrites if f['envelope'].get('return',{}).get('answerId',-1)==start['envelope']['call']['questionId'] and f['lastChunkNs']<getHttp[0]['lastChunkNs']];assert len(prepared)==1 and prepared[0]['writeCompletedInCapture']
  receipt=calls(chosenWrites,0xc7a29de2a4807355,0);body=calls(chosenWrites,0xc7a29de2a4807355,1);assert len(receipt)==len(body)==1
  assert body[0]['envelope']['call']['target']['promisedAnswer']['questionId']==reply[0]['envelope']['call']['questionId']
  receiptReturn=next(f for f in chosenReads if f['envelope'].get('return',{}).get('answerId',-1)==receipt[0]['envelope']['call']['questionId'])
  assert body[0]['lastChunkNs']<receiptReturn['lastChunkNs']
 bodyReturn=next(f for f in chosenReads if f['envelope'].get('return',{}).get('answerId',-1)==body[0]['envelope']['call']['questionId'])
 assert (end[0]['firstChunkNs']<bodyReturn['lastChunkNs'])==(side=='baseline')
 combined=sorted([{**f,'direction':'node-to-child'}for f in chosenReads]+[{**f,'direction':'child-to-node'}for f in chosenWrites],key=lambda f:f['lastChunkNs'])
 selected[side]={'invocationId':'node-1.1-invocation-2','connection':directory.name.removesuffix('-child-read'),'nodeToChildMessages':len(chosenReads),'childToNodeSubmittedMessages':len(chosenWrites),'childToNodeCompletedMessages':sum(f['writeCompletedInCapture'] for f in chosenWrites),'messageKinds':{direction:dict(collections.Counter(next(iter(f['envelope']))for f in frames)) for direction,frames in [('nodeToChild',chosenReads),('childToNode',chosenWrites)]},'messages':combined,'note':'Raw socket diagnostic timing is not performance evidence. Parent includes its per-call bootstrap and a final submitted but uncompleted Abort; candidate warm slice excludes prior session bootstrap/observeDrain and ends before next open.'}
root.joinpath('selected-session-messages.json').write_text(json.dumps(selected,indent=2)+'\n')
print(json.dumps({side:{k:v for k,v in x.items() if k!='messages'}for side,x in selected.items()},indent=2))
