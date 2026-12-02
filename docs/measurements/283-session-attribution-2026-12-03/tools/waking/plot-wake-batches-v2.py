import json,sys
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
r=Path(sys.argv[1]);summary=json.loads((r/'scheduler-summary.json').read_text());fig,axes=plt.subplots(2,1,figsize=(12,6),sharex=True,constrained_layout=True)
for ax,(side,s)in zip(axes,summary.items()):
 d=next(r.glob('trial-*-'+side))/'scheduler';data=json.loads((d/'on-cpu-intervals.json').read_text());lo=s['windowNs'][0]+1_000_000_000;hi=lo+20_000_000
 for role,y,color in[('node',3,'#2879b9'),('copy',2,'#e17b2c')]:
  intervals=[((max(a,lo)-lo)/1e6,(min(b,hi)-max(a,lo))/1e6)for a,b in data[role]if a<hi and b>lo];ax.broken_barh(intervals,(y-.22,.44),facecolors=color)
 rows=[json.loads(l)for l in(r/(side+'-call-wire-correlations.jsonl')).open()]
 for field,y,color in[('httpDecodedNs',1,'#18865b'),('headerWriteNs',0,'#9135a4')]:
  xs=[(x[field]-lo)/1e6 for x in rows if lo<=x[field]<hi];ax.scatter(xs,[y]*len(xs),s=13,color=color,marker='|')
 ax.set_yticks([0,1,2,3],['Header captured in write batch','HTTP decoded','Copy on CPU','Node on CPU']);ax.set_ylim(-.5,3.5);ax.set_xlim(0,20);ax.grid(axis='x',alpha=.2);ax.set_title('Parent, one copy'if side=='baseline'else'After, one observed copy',loc='left',fontsize=11)
 ax.text(1,1.04,'Fixed 20 ms slice at measurement +1 s',transform=ax.transAxes,ha='right',fontsize=8,color='#555')
axes[-1].set_xlabel('Milliseconds within slice');fig.suptitle('Diagnostic capture: scheduling and response batches',fontsize=13)
fig.savefig(r/'wake-batch-timeline-v2.png',dpi=180);fig.savefig(r/'wake-batch-timeline-v2.svg')
