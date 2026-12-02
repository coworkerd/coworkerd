import json,sys
from pathlib import Path
r=Path(sys.argv[1]);out=[]
for mode in ['sse','slow']:
 for role in ['node','child']:
  values={}
  for side in ['baseline','candidate']:
   directory=('node-heap-'+side+'-'+mode+'-1') if role=='node' else ('modern-'+side+'-'+mode+('-2' if side=='baseline' and mode=='slow' else '-1'))
   alloc=json.loads((r/directory/'allocations.json').read_text())
   resident=json.loads((r/('resident-'+side+'-'+mode+'-3')/'residency.json').read_text())
   values[side]={'requestedKiB':alloc['requestedKiBPerWait'],'buffer64KiBResidentKiB':resident[role]['residentKiBPerWait'],'rssKiB':resident['measurementSummary']['rssKiBPerWait']['daemon' if role=='node' else 'ordinary']}
  values['delta']={key:values['candidate'][key]-values['baseline'][key] for key in values['baseline']}
  values['otherRequestedDeltaKiB']=values['delta']['requestedKiB']+64
  out.append({'mode':mode,'role':role,**values})
(r/'memory-summary.json').write_text(json.dumps(out,indent=2)+'\n');print(json.dumps(out,indent=2))
