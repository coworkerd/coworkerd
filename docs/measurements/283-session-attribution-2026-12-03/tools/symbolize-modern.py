import json,sys
from pathlib import Path
r=Path(sys.argv[1])
for d in sorted(p for p in r.iterdir() if p.is_dir() and p.name.startswith(('modern-', 'node-heap-'))):
 p=d/'allocations.json'
 if not p.exists():continue
 data=json.loads(p.read_text());ids={x['stack'] for x in data['diff']}
 addresses=sorted({pc for i in ids for pc in data['stacks'][i] if pc>0})
 (d/'addresses.txt').write_text(''.join(hex(a)+'\n' for a in addresses))
 print(d.name,len(ids),len(addresses))
