import collections,json,sys
from pathlib import Path
r=Path(sys.argv[1]);by=collections.defaultdict(list)
for line in (r/'scheduling.jsonl').read_text().splitlines():
 d=json.loads(line)
 for row in d['rows']:by[(row['pid'],row['tid'],row['start'])].append((d['monoNs'],row))
out=[]
for (pid,tid,start),samples in by.items():
 a,b=samples[0][1],samples[-1][1];delta=[int(y)-int(x) for x,y in zip(a['schedstat'],b['schedstat'])]
 out.append({'pid':pid,'tid':tid,'start':start,'samples':len(samples),'observedSeconds':(samples[-1][0]-samples[0][0])/1e9,'schedstatDelta':delta,'wchan':dict(collections.Counter(s[1]['wchan'] for s in samples)),'contextSwitchDelta':{k:b['switches'][k]-v for k,v in a['switches'].items()}})
out.sort(key=lambda x:-x['schedstatDelta'][0]);(r/'scheduling-summary.json').write_text(json.dumps(out,indent=2)+'\n');print(json.dumps(out[:4],indent=2))
