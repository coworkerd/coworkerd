import json,collections
from pathlib import Path
r=Path(__file__).parent;p=r/'pipeline-abba-1';rows=[json.loads(x) for x in (p/'windows.jsonl').read_text().splitlines()]
windows=[x for x in rows if x['type']=='window-status'];assert len(windows)==8
out=[]
for w in windows:
 d=p/f"trial-{w['round']}-{w['side']}";samples=[json.loads(x) for x in (d/'lifecycle.jsonl').read_text().splitlines()]
 assert samples and all(a['monotonicNs']<=b['monotonicNs'] and a['publication']<b['publication'] for a,b in zip(samples,samples[1:]))
 stats=json.loads((d/'lifecycle-observer.stderr').read_text());assert stats['samples']==len(samples)
 assert json.loads((d/'observer-exit.json').read_text())['code']==0
 if w['exit']!=0:out.append({k:w.get(k) for k in ['side','round','clients','exit','error']});continue
 m=w['measured'];start=int(m['warmWindowNs'][0]);end=int(m['windowNs'][1]);selected=[x for x in samples if start<=x['monotonicNs']<=end];assert selected
 gaps=[{'beforeNs':a['monotonicNs'],'afterNs':b['monotonicNs'],'missed':b['publication']-a['publication']-1} for a,b in zip(samples,samples[1:]) if b['publication']>a['publication']+1 and a['monotonicNs']<=end and b['monotonicNs']>=start]
 active=[x for x in selected if x['lifecycle'].get('copyOwners')];assert active
 first=min(x['instance'] for x in active[0]['lifecycle']['copyOwners']);peaks=collections.defaultdict(int)
 for x in selected:
  assert x['lifecycle']['copyCpuCapacityPermille']==6000
  for owner in x['lifecycle'].get('copyOwners',[]):peaks[str(owner['instance'])]=max(peaks[str(owner['instance'])],owner['cpuPermille'])
 cpu=m['cpu']['processes'];c=w['endpointCounts'];probes=w['probeAccounting']['counts']['node-1'];expected=m['n']+sum(m['warmup']['completed']);assert c['deltas']['node-1']-probes==expected
 out.append({'side':w['side'],'round':w['round'],'clients':w['clients'],'exit':0,'n':m['n'],'rps':1000*m['n']/m['elapsedMs'],'medianMs':m['p50Ms'],'p99Ms':m['p99Ms'],
 'internalProbes':probes,'warmAndMeasurementNs':[start,end],'lifecycleSamples':len(selected),'trialObserver':stats,'windowPublicationGaps':gaps,
 'firstOwner':first,'firstOwnerObservedPeakPermille':peaks[str(first)],'allOwnerObservedPeaksPermille':dict(peaks),
 'maxCopyThreads':max(x['lifecycle']['copyThreads'] for x in selected),'maxReportedOwners':max(len(x['lifecycle'].get('copyOwners',[])) for x in selected),
 'copyStartsBefore':c['before']['node-1']['lifecycle']['copyThreadStarts'],'copyStartsAfter':c['after']['node-1']['lifecycle']['copyThreadStarts'],
 'nodeCpu':cpu['node']['main']['percentOfCore'],'childCpu':cpu['worker']['percentOfCore'],'childBusiestCpu':cpu['worker']['busiest']['percentOfCore']})
summary=json.loads((p/'summary.json').read_text());comparisons=[]
for width in [8,32]:
 cells={x['side']:x for x in summary['cells'] if x['clients']==width}
 if set(cells)=={'baseline','candidate'}:
  a,b=cells['baseline'],cells['candidate'];comparisons.append({'clients':width,'baselineRps':a['rps'],'candidateRps':b['rps'],'changePercent':100*(b['rps']/a['rps']-1),'baselineWindows':a['windows'],'candidateWindows':b['windows']})
result={'windows':out,'comparisons':comparisons,'invalid':summary['invalid']};(r/'pipeline-abba-results.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result,indent=2))
