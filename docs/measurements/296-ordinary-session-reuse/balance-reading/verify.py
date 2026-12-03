import collections,gzip,hashlib,json
from pathlib import Path
root=Path(__file__).resolve().parent
pair=json.loads((root/'pair.json').read_text());manifest=json.loads((root/'manifest.json').read_text());assert len(manifest)==3
key=lambda e:tuple(e[n] for n in ('invocationId','generation','owner','session','sequence'))
results=[]
for item in manifest:
 data=(root/item['file']).read_bytes();assert hashlib.sha256(data).hexdigest()==item['sha256'];r=json.loads(gzip.decompress(data));assert r['exit']==0 and r['product']==pair['product']
 for n,h in r['inputs'].items():assert h==(pair['fixtureSha256'] if n=='stateless-cpu-growth.mjs' else pair['binaries'][n])
 assert len(r['rounds'])==2 and all(set(q['statuses'])=={'200'} for q in r['rounds'])
 replies=sum(q['statuses']['200'] for q in r['rounds'])
 for q in r['quotas']:
  for n in q['records']:assert n['nanoCpus']==4000000000 and n['cpuMax']=='400000 100000'
 assert r['quotas']
 indexed=collections.defaultdict(list);apps=collections.defaultdict(list)
 for e in r['nativeEvents']:
  indexed[key(e)].append(e)
  if e['kind']=='application' and e['role']=='ordinary':apps[e['invocationId']].append(e)
 assert len(apps)==replies
 for events in apps.values():
  assert sum(e['phase']=='prepared' for e in events)==1
  assert sum(e['phase']=='fenced' for e in events)<=1
 balances=r['balanceEvents'];assert len({key(e) for e in balances})==len(balances)
 linked=0;other_owner=0;other_kind=0
 for b in balances:
  es=indexed[key(b)];counts=collections.Counter(e['phase'] for e in es);assert counts['submitted']==counts['fenced']==1
  if es[0]['kind']!='application':other_kind+=1;continue
  all_events=apps[b['invocationId']];p=[e for e in all_events if e['phase']=='prepared'];assert len(p)==1
  assert sum(e['phase']=='submitted' for e in all_events)==2
  assert p[0]['sourceLine']>max(e['sourceLine'] for e in es)
  assert p[0]['generation']==b['generation']
  other_owner+=p[0]['owner']!=b['owner'];linked+=1
 balance_ids={b['invocationId'] for b in balances if b['invocationId'] in apps}
 assert len(balance_ids)==linked
 for identity,events in apps.items():
  assert sum(e['phase']=='submitted' for e in events)==(2 if identity in balance_ids else 1)
  assert sum(e['phase']=='fenced' for e in events)==int(identity in balance_ids)
  for attempt in {key(e) for e in events}:
   phases=collections.Counter(e['phase'] for e in indexed[attempt])
   assert phases['submitted']==1 and phases['prepared']+phases['fenced']==1
 opens=sum(e['phase']=='submitted' for es in apps.values() for e in es)
 assert opens==replies+linked and other_owner==linked
 results.append({'run':r['run'],'calls':replies,'opens':opens,'balanceRedirects':linked,'differentOwner':other_owner,'nonApplicationBalance':other_kind,'balanceShareOfCalls':linked/replies,'balanceShareOfOpens':linked/opens})
assert {r['run'] for r in results}=={1,2,3}
totals={k:sum(r[k] for r in results) for k in ('calls','opens','balanceRedirects')}
totals['balanceShareOfCalls']=totals['balanceRedirects']/totals['calls'];totals['balanceShareOfOpens']=totals['balanceRedirects']/totals['opens']
print(json.dumps({'runs':results,'totals':totals},indent=2))
