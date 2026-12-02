import json
from pathlib import Path
r=Path(__file__).parent/'pipeline-correctness-4';out={}
for side in ['baseline','candidate']:
 records=json.loads((r/side/'records.json').read_text());proof=[]
 for row in records:
  if row['id']not in ['warm','refused-descriptors','refused-memory']:continue
  old={x['invocationId'] for x in row['before']['executions']};native=[x for x in row['after']['executions'] if x['invocationId']not in old][0]
  matches=[]
  for p in (r/side).glob('wire-and-stages/decoded-wire/*-child-read/envelopes.json'):
   reads=json.loads(p.read_text());writes=json.loads((p.parent.with_name(p.parent.name.replace('-child-read','-child-write'))/'envelopes.json').read_text())
   for i,o in enumerate(reads):
    if native['invocationId']not in o['descriptorInvocationIds']:continue
    q=o['envelope']['call']['questionId'];returns=[x for x in writes if x['firstChunkNs']>=o['firstChunkNs'] and x['envelope'].get('return',{}).get('answerId')==q];assert returns
    returned=returns[0];e={'clientId':row['id'],'invocationId':native['invocationId'],'stream':p.parent.name,'openFrame':o,'openReturn':returned}
    if side=='candidate':
     h,request=reads[i+1:i+3];hc=h['envelope']['call'];rc=request['envelope']['call']
     assert hc['interfaceId']=='17439792939827033389' and hc['methodId']==0
     assert hc['target']=={'promisedAnswer':{'questionId':q,'transform':[{'getPointerField':0},{'getPointerField':1}]}}
     assert rc['interfaceId']=='10562695936762178410' and rc['methodId']==1
     assert rc['target']=={'promisedAnswer':{'questionId':hc['questionId'],'transform':[{'getPointerField':0}]}}
     assert o['ioSequences']==h['ioSequences']==request['ioSequences']
     assert request['lastChunkNs']<returned['firstChunkNs']
     e.update(getHttpFrame=h,httpRequestFrame=request,pipelinedBeforeOpenReturn=True)
    elif row['id']=='warm':
     http=[x for x in reads[i+1:] if x['envelope'].get('call',{}).get('interfaceId')=='17439792939827033389'][0]
     assert http['firstChunkNs']>returned['lastChunkNs'];e['getHttpFrame']=http
    matches.append(e)
  assert len(matches)==1;proof+=matches
 out[side]=proof
(r/'pipeline-wire-validation.json').write_text(json.dumps(out,indent=2)+'\n');print('PASS candidate warm and both refused requests pipeline getHttp/request before open Return; baseline warm waits')
