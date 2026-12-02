#!/usr/bin/env python3
import collections,gzip,json
from pathlib import Path
root=Path(__file__).resolve().parent
raw=root/'raw'
def lines(path):
 with gzip.open(path,'rt') as f:
  for line in f:yield json.loads(line)
observations=list(lines(raw/'observations.jsonl.gz'))
windows=[o for o in observations if o['type']=='window-result']
executions=collections.defaultdict(list)
native=collections.defaultdict(list)
loads={}
rejected=[]
for o in lines(raw/'node-events.jsonl.gz'):
 d=o['data'];key=d['invocationId']
 if o['tag']=='execution':executions[key].append(d)
 elif o['tag']=='native-shared-test':native[key].append(d)
 elif o['tag']=='load-check':
  assert key not in loads
  loads[key]=d
 else:rejected.append(d)
results=[]
for w in windows:
 data=json.loads(gzip.decompress((raw/(w['window']+'.json.gz')).read_bytes()))
 sent={r['id']:r for r in data['requests']}
 worker={r['id']:r for r in data['audit']['records']}
 assert len(sent)==len(data['requests'])==len(worker)==data['audit']['total']
 assert not data['audit']['overflow'] and data['clientFailures']==0
 assert set(sent)==set(worker)
 assert all(r['count']==1 for r in worker.values())
 assert all(r['complete'] and r['valid'] and r['status']==200 for r in sent.values())
 assert not data['lateEvents']
 byInvocation={}
 for identity,r in worker.items():
  assert r['nodes']==['node-1'] and r['window']==w['window']
  assert len(r['invocations'])==1
  invocation=r['invocations'][0]
  assert invocation==sent[identity]['headers']['x-diagnostic-invocation']
  assert sent[identity]['headers']['x-diagnostic-id']==identity
  assert invocation not in byInvocation
  byInvocation[invocation]=identity
  assert len(executions[invocation])==1
  assert collections.Counter(x['phase'] for x in native[invocation])=={'submitted':1,'prepared':1}
 linkedLoads=[]
 for key,row in loads.items():
  if row['forInvocationId'] not in byInvocation:continue
  identity=byInvocation[row['forInvocationId']]
  phases=native[key]
  assert collections.Counter(x['phase'] for x in phases)=={'submitted':1,'prepared':1}
  assert {x['kind'] for x in phases}=={'load-check'}
  assert row['ok'] is True and row['coldLoad'] is False
  linkedLoads.append({'loadCheck':row,'requestIdentity':identity,'phase':sent[identity]['phase'],
   'operation':sent[identity]['operation'],'client':sent[identity],'worker':worker[identity],
   'applicationExecution':executions[row['forInvocationId']][0], 'nativeLoadPhases':phases})
 # State history retains the last 1024 rows. Only its last observed native sequence
 # supplies each quiescent boundary; the full streamed trace supplies the interior.
 def bound(state):
  rows=state['node-1']['executions']
  return max(a.get('sequence',0) for e in rows for a in e.get('openAttempts',[]))
 first,last=bound(w['before']),bound(w['snapshots'][-1])
 inInterval={key for key,phases in native.items() if any(first<x['sequence']<=last for x in phases)}
 expected=set(byInvocation)|{x['loadCheck']['invocationId'] for x in linkedLoads}
 assert inInterval==expected,(w['window'],inInterval-expected,expected-inInterval)
 delta=w['dispatchDelta']
 assert delta['node-1']==len(expected)==last-first
 assert delta['node-2']==delta['node-3']==0
 for n in ['node-1','node-2','node-3']:
  assert w['before'][n]['identity']==w['snapshots'][-1][n]['identity']
 results.append({'window':w['window'],'sent':len(sent),'warmReplies':w['warmReplies'],'timedReplies':w['timedReplies'],
  'controlReplies':sum(r['phase']=='control' for r in sent.values()),'completeReplies':len(sent),
  'handlerEntries':len(worker),'duplicateHandlerIds':0,'handlerWithoutClient':0,'handlerWithoutCompleteReply':0,
  'clientWithoutHandler':0,'nativeOpens':delta['node-1'],'internalLoadProbes':len(linkedLoads),
  'unexplainedNativeOpens':0,'nativeSequenceBounds':[first,last],'loadLinks':linkedLoads})
assert len(results)==8
summary={'windows':len(results),'sent':sum(r['sent'] for r in results),'warmReplies':sum(r['warmReplies'] for r in results),
 'timedReplies':sum(r['timedReplies'] for r in results),'controlReplies':sum(r['controlReplies'] for r in results),
 'handlerEntries':sum(r['handlerEntries'] for r in results),'duplicateHandlerIds':0,'handlerWithoutClient':0,
 'handlerWithoutCompleteReply':0,'clientWithoutHandler':0,'internalLoadProbes':sum(r['internalLoadProbes'] for r in results),
 'unexplainedNativeOpens':0,'windowsWithExtraOpen':sum(r['internalLoadProbes']>0 for r in results),
 'runnerExit':1,'identityAssertionsPassed':True,'attributionAssertionsPassed':True,
 'originalHistoricalWindowAttributed':False,'results':results}
(root/'attribution.json').write_text(json.dumps(summary,indent=2)+'\n')
print(json.dumps({k:v for k,v in summary.items() if k!='results'},indent=2))
