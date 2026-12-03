import json
from pathlib import Path
rows=json.loads(Path(__file__).with_name('samples.json').read_text())
assert len(rows)==20
transient=[]
for row in rows:
 assert len(row['quotas'])==2
 for cluster in row['quotas']:
  for node in cluster['records']:
   assert node['nanoCpus']==4000000000 and node['cpuMax']=='400000 100000'
 for name,case in row['cases'].items():
  assert case['exit']==0 and case['pass'].startswith('PASS '+name)
 events=row['cases']['durable-threaded-retirement']['events']
 baseline=next(e['baseline']for e in events if 'baseline'in e)
 states=[e['state']for e in events if 'state'in e]
 assert baseline['reservedBytes']==581632 and states[-1]['reservedBytes']==588424
 assert all(s['nativeSocketReservedBytes']==557056 and s['retainedAttemptBytes']==4096 for s in [baseline]+states)
 if any(s['reservedBytes']==baseline['reservedBytes']for s in states):transient.append(row['sample'])
 if 'inputs'in row:
  assert row['inputs']['source']=='3824a677e84d3bedcef729aa76a6ab8f22568e3a'
  assert row['inputs']['kernel']=='9f375320addb8a8986d11d97540d25da45d726d7'
assert transient==[2,3,7,12,16,17]
print('20/20 each case; transient equal-byte samples:',transient)
