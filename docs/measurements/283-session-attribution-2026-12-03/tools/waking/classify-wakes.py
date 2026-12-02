import collections,json,math,sys
from pathlib import Path
r=Path(sys.argv[1]);summary=json.loads((r/'scheduler-summary.json').read_text());out={}
def q(v):
 if not v:return None
 v=sorted(v);return dict(n=len(v),medianUs=v[math.ceil(len(v)*.5)-1]/1000,p99Us=v[math.ceil(len(v)*.99)-1]/1000,minUs=v[0]/1000,maxUs=v[-1]/1000)
for side,s in summary.items():
 d=next(r.glob('trial-*-'+side))/'scheduler';before={x['pid']:x['fds']for x in json.loads((d/'host-map-before.json').read_text())if x['pid']==x['tid']};after={x['pid']:x['fds']for x in json.loads((d/'host-map-after.json').read_text())if x['pid']==x['tid']};targets=json.loads((d/'targets.json').read_text());pipe=before[targets['child']]['3'];assert pipe.startswith('pipe:')and after[targets['child']]['3']==pipe;assert pipe in before[targets['node']].values()and pipe in after[targets['node']].values();rows=[]
 for line in(d/'waking-outstanding-full.jsonl').open():
  x=json.loads(line)
  if not x['outstandingApplicationCalls']or not x.get('peerInitiator'):continue
  w=x['waking'][0];c=w['syscall'];kind='outside-recorded-syscall';fd=None;target=None
  if c:
   kind=c['name'];fd=int(c['args'].split(',')[0].strip(),16);a=before.get(w['contextPid'],{}).get(str(fd));b=after.get(w['contextPid'],{}).get(str(fd));target=a if a==b else None
   if c['nr']==64 and w['contextPid']==targets['child']and fd==3:kind='event-pipe-write'
   elif c['nr']in[64,66,206,211]and target and target.startswith('socket:'):kind='stable-socket-'+c['name']
   elif c['nr']in[63,65,207,212]and target and target.startswith('socket:'):kind='stable-socket-'+c['name']
   elif c['nr']==57:kind='close'
   elif c['nr']==66:kind='writev-transient-fd'
  x.update(peerOperation=kind,peerFd=fd,stableFdTarget=target);rows.append(x)
 (d/'peer-wake-operations.jsonl').write_text(''.join(json.dumps(x,separators=(',',':'))+'\n'for x in rows));roles={}
 for role in['node','copy']:
  rs=[x for x in rows if x['role']==role];groups={}
  for kind in sorted({x['peerOperation']for x in rs}):
   xs=[x for x in rs if x['peerOperation']==kind];groups[kind]=dict(n=len(xs),writeEnterToRun=q([x['peerWriteEnterToRunNs']for x in xs if'peerWriteEnterToRunNs'in x]),writeExitToRun=q([x['peerWriteExitToRunNs']for x in xs if'peerWriteExitToRunNs'in x]))
  roles[role]=groups
 out[side]=roles
(r/'peer-wake-summary.json').write_text(json.dumps(out,indent=2)+'\n');print(json.dumps(out,indent=2))
