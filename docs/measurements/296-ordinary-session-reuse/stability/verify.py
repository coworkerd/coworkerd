import gzip, hashlib, json
from pathlib import Path
root=Path(__file__).resolve().parent
manifest=json.loads((root/'manifest.json').read_text())
failures=[]; growth_misses=0; overlap_misses=0; replies=0
for item in manifest:
    data=(root/item['file']).read_bytes()
    assert hashlib.sha256(data).hexdigest()==item['sha256']
    record=json.loads(gzip.decompress(data))
    assert record['productSource']=='82e076abfba03b84a6876114f8f29b3c8cd72b0c'
    if record['exit']!=0: failures.append(record['run'])
    assert record['quotas']
    for cluster in record['quotas']:
        for node in cluster['records']:
            assert node['nanoCpus']==4000000000 and node['cpuMax']=='400000 100000'
    assert len(record['rounds'])==2
    for round in record['rounds']:
        peaks={}; overlap=False
        for sample in round['samples']:
            for owner in sample['copyOwners']:
                key=str(owner['instance']);peaks[key]=max(peaks.get(key,0),owner['cpuPermille'])
            overlap |= sum(copy.get('active',0)>0 for copy in sample['residentWorkers'])>=2
        assert peaks==round['peaks'] and overlap==round['bothActive']
        growth_misses+=sum(p>=700 for p in peaks.values())<2
        overlap_misses+=not overlap
        assert set(round['statuses'])=={'200'}
        replies+=round['statuses']['200']
result={'runs':len(manifest),'failedRuns':failures,'growthMisses':growth_misses,'overlapMisses':overlap_misses,'HTTP200':replies}
print(json.dumps(result,indent=2))
assert len(manifest)==30 and not failures and not growth_misses and not overlap_misses
