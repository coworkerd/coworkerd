import json,re
from pathlib import Path
root=Path(__file__).resolve().parent
read=lambda n:json.loads((root/n).read_text())
pair=read('pair.json');v=read('verdict.json');assert pair['product']==v['product'] and pair['kernel']==v['kernel']
for platform,count in [('linux',261),('macos',227)]:
 tests=read(platform+'-tests.json');inventory=read(platform+'-inventory.json');names=[t['name'] for t in tests]
 assert len(tests)==len(set(names))==len(inventory)==count and set(names)==set(inventory)
 assert all(t['outcome']=='passed' for t in tests)
assert set(read('ci-required-linux-tests.json'))<=set(read('linux-inventory.json'))
kt=read('kernel-tests.json');assert len(kt)==len(set(kt))==33
named=read('named-cluster-verified.json');assert len(named)==7 and all(t['exit']==0 for t in named)
tsan=read('routing-tsan-verified.json');assert tsan['exit']==0 and tsan['controls']==20
assert len(tsan['routing'])==8 and set(tsan['routing'].values())=={1}
assert len(tsan['journal'])==8 and set(tsan['journal'].values())=={20}
cases=read('cluster-tests.json');inventory=(root/'cluster-inventory.txt').read_text().splitlines();assert len(cases)==len(inventory)==100
assert {t['name'] for t in cases}==set(inventory) and len({t['name'] for t in cases})==100
full=read('four-cpu-cluster-verified.json');assert full['passed']==full['expected']==100
assert not any(full[k] for k in ['missing','unexpected','duplicates','failures','runnerExit'])
quotas=[json.loads(l) for l in (root/'cluster-quotas.jsonl').read_text().splitlines()];assert len(quotas)==full['quotaRecords']
for q in quotas:
 for n in q['records']:
  assert 0<n['nanoCpus']<=4e9
  amount,period=map(int,n['cpuMax'].split());assert amount/period==n['nanoCpus']/1e9
profiles=read('profile-summaries.json');assert len(profiles)==3
for p in profiles:assert p['program']=='coworkerd-threaded' and p['profileProgramSha256']==pair['binaries']['coworkerd-threaded'] and p['sourceDigestField']=='workerdSha256'
for phase in ['startup','steady']:assert pair['binaries']['coworkerd-threaded'] in (root/f'coworkerd-syscalls-{phase}.txt').read_text()
assert all(re.fullmatch('[a-f0-9]{64}',h) for h in read('retained-log-hashes.json').values())
assert read('kernel-provenance.json')['commit']==pair['kernel']
assert 'not yet run' in v['hostedFinalPair']
print(json.dumps({'kernelTargets':33,'linuxTests':261,'macosTests':227,'fullCluster':100,'namedCases':7,'routingTsan':'passed','hostedPublishedPair':'pending'},indent=2))
