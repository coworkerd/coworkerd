import json,sys
from pathlib import Path
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
r=Path(sys.argv[1]);summary=json.loads((r/'scheduler-summary.json').read_text());fig,axes=plt.subplots(2,1,figsize=(12,4.7),sharex=True,constrained_layout=True)
for ax,(side,s) in zip(axes,summary.items()):
 d=next(r.glob('trial-*-'+side))/'scheduler';data=json.loads((d/'on-cpu-intervals.json').read_text());lo=s['windowNs'][0]+1_000_000_000;hi=lo+50_000_000
 for role,y,color in [('node',1,'#2879b9'),('copy',0,'#e17b2c')]:
  intervals=[((max(a,lo)-lo)/1e6,(min(b,hi)-max(a,lo))/1e6)for a,b in data[role]if a<hi and b>lo];ax.broken_barh(intervals,(y-.25,.5),facecolors=color)
 ax.set_yticks([0,1],['Copy thread','Node main']);ax.set_ylim(-.6,1.6);ax.set_xlim(0,50);ax.grid(axis='x',alpha=.2)
 ax.set_title(('Parent, one copy'if side=='baseline'else'After, free growth (one observed copy)')+f" — full-window simultaneous on-CPU: {s['bothOnCpuPercent']:.2f}%",loc='left',fontsize=11)
 ax.text(1,1.04,'50 ms slice begins exactly 1 s after measurement start',transform=ax.transAxes,ha='right',fontsize=8,color='#555')
axes[-1].set_xlabel('Milliseconds within the fixed 50 ms slice')
fig.suptitle('Actual scheduler intervals: concurrent execution vs alternating execution',fontsize=13)
fig.savefig(r/'on-cpu-timeline.png',dpi=180);fig.savefig(r/'on-cpu-timeline.svg')
