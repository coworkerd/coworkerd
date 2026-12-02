import collections,itertools,json,struct,sys
from pathlib import Path
r=Path(sys.argv[1]);summary={}
for side in ['baseline','candidate']:
 measured={x['invocationId']:x for x in map(json.loads,(r/(side+'-correlated-stages.jsonl')).read_text().splitlines())};child={};found={};http={};opens={};connections=0
 for path in(r/(side+'-stage-records')).glob('cow283-stage-*.bin'):
  raw=path.read_bytes();magic,count,overflow,pid,tid,capacity=struct.unpack_from('<6Q',raw);assert magic==0x28357001 and overflow==0
  for i in range(count):
   ns,cpu,seq,kind,n,identity=struct.unpack_from('<QQQII96s',raw,4096+128*i)
   if kind not in[3,8]:continue
   identity=identity[:n].decode();row=child.setdefault(identity,{'pid':pid,'tid':tid});key='httpNs'if kind==3 else'headersNs';assert key not in row;row[key]=ns
 def process(events):
  global connections
  if not events:return
  connections+=1
  if any(e['descriptorInvocationIds'] and all('-trial-' in identity for identity in e['descriptorInvocationIds']) for e in events):
   assert all(e['lastChunkNs'] < min(x['stages']['node.received'] for x in measured.values()) for e in events)
   return
  events.sort(key=lambda x:(x['firstChunkNs'],x['direction'],x['streamIndex']));questions={};dispatchers={};contexts={};localOpens={}
  for e in events:
   env=e['envelope']
   if e['direction']=='read'and'call'in env:
    c=env['call'];kind=(c['interfaceId'],c['methodId']);qid=c['questionId'];target=c['target'];identity=None
    if kind in [('12334430216683599353',0),('11585283210751743057',0)]:
     assert len(e['descriptorInvocationIds'])==1;identity=e['descriptorInvocationIds'][0];localOpens[identity]=e['lastChunkNs'];opens.setdefault(identity,[]).append({'connection':e['connection'],'readNs':e['lastChunkNs']})
    elif kind in [('17439792939827033389',0),('10562695936762178410',1)]:
     if 'promisedAnswer'in target:identity=questions.get(target['promisedAnswer']['questionId'])
     elif 'importedCap'in target:identity=dispatchers.get(target['importedCap'])
     assert identity,(side,e)
    questions[qid]=identity
    if kind==('10562695936762178410',1):
     caps=c['params']['capTable'];assert len(caps)==1 and'senderHosted'in caps[0];contexts[caps[0]['senderHosted']]=identity;assert identity not in http;http[identity]={'readNs':e['lastChunkNs'],'openReadNs':localOpens[identity]}
   elif e['direction']=='write'and'return'in env:
    ret=env['return'];identity=questions.get(ret['answerId'])
    if identity and'results'in ret:
     for cap in ret['results'].get('capTable',[]):
      if'senderHosted'in cap:dispatchers[cap['senderHosted']]=identity
   elif e['direction']=='write'and'call'in env:
    c=env['call']
    if(c['interfaceId'],c['methodId'])!=('16875645794291246010',0):continue
    assert'importedCap'in c['target'];identity=contexts.get(c['target']['importedCap']);assert identity and identity not in found;assert e['writeCompletedInCapture'];st=child[identity];assert st['headersNs']>=st['httpNs']>=http[identity]['readNs']>=http[identity]['openReadNs'];assert e['firstChunkNs']>=st['headersNs']
    row=dict(invocationId=identity,connection=e['connection'],headerFrame=e['streamIndex'],ioSequences=e['ioSequences'],openReadNs=http[identity]['openReadNs'],httpReadNs=http[identity]['readNs'],httpDecodedNs=st['httpNs'],headersOfferedNs=st['headersNs'],headerWriteNs=e['firstChunkNs'],headerWriteCompleteNs=e['writeCompletionNs'],childPid=st['pid'],childTid=st['tid'],openAttempts=opens[identity],measured=identity in measured)
    if identity in measured:
     node=measured[identity]['stages'];assert row['headerWriteNs']<=node['node.workerd-headers'];row.update(nodeReceivedNs=node['node.received'],nodeOpenSendNs=node['node.open-runtime-send'],nodeHeadersNs=node['node.workerd-headers'],nodeEndNs=node['node.response-end'])
    found[identity]=row
 current=None;group=[];frames=0
 with(r/(side+'-wire-frames.jsonl')).open()as meta,(r/(side+'-wire-envelopes.jsonl')).open()as envelopes:
  for a,b in itertools.zip_longest(meta,envelopes):
   assert a is not None and b is not None;e=json.loads(a);e['envelope']=json.loads(b);frames+=1
   if current is not None and e['connection']!=current:process(group);group=[]
   current=e['connection'];group.append(e)
 process(group);assert set(measured)<=set(found),(side,len(measured),len(found),list(set(measured)-set(found))[:5]);assert sum(x['measured']for x in found.values())==len(measured)
 (r/(side+'-call-wire-correlations.jsonl')).write_text(''.join(json.dumps(x,separators=(',',':'))+'\n'for x in found.values()))
 summary[side]=dict(measuredCalls=len(measured),allCorrelatedCalls=len(found),connections=connections,frames=frames,allMeasuredCallsMatched=True)
(r/'call-wire-join-summary.json').write_text(json.dumps(summary,indent=2)+'\n');print(json.dumps(summary,indent=2))
