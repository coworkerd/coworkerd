import pathlib,re,json,sys,hashlib
p=pathlib.Path(sys.argv[1]);lines=p.read_text().splitlines();events=[];pending={};holds=[]
pattern=re.compile(r'\[reader-order\] ns=(\d+) boundary=(\S+) phase=(\S+) writing=(\d+) value=(\d+) detail=(\d+)')
for lineNo,line in enumerate(lines,1):
 m=pattern.search(line)
 if not m:continue
 prefix=line[:m.start()].strip();ns,boundary,phase,writing,value,detail=m.groups();e=dict(sourceLine=lineNo,prefix=prefix,ns=int(ns),boundary=boundary,phase=phase,writing=int(writing),value=int(value),detail=int(detail));events.append(e);key=(prefix,boundary)
 if phase=='read-held':
  assert key not in pending, ('overlapping hold',key,lineNo)
  pending[key]=e
 elif phase=='read-released':
  assert key in pending, ('release without hold',key,lineNo)
  start=pending.pop(key);holds.append(dict(start=start,end=e,durationMs=(e['ns']-start['ns'])/1e6))
assert events, 'No reader events: cannot establish event order'
result=dict(logSha256=hashlib.sha256(p.read_bytes()).hexdigest(),eventCount=len(events),completedHolds=len(holds),unreleased=list(pending.values()),longest=sorted(holds,key=lambda x:x['durationMs'],reverse=True)[:30])
print(json.dumps(result,indent=2))
