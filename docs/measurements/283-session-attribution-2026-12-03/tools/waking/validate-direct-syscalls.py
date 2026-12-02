import collections,json,re,sys
from pathlib import Path
r=Path(sys.argv[1]);pat=re.compile(r'^\s*.*?\s+(-?\d+)/(-?\d+)\s+\[(\d+)\]\s+(\d+)\.(\d+):\s+raw_syscalls:(sys_enter|sys_exit):\s+NR (-?\d+) (.*)$')
def rows(path):
 for line in path.open():
  if not line.strip():continue
  m=pat.fullmatch(line.rstrip('\n'));assert m,line;pid,tid,cpu,sec,ns,kind,nr,args=m.groups();a=tuple(int(x.strip(),16)for x in args[1:-1].split(','))if kind=='sys_enter'else(int(args[2:]),);yield(int(pid),int(tid),int(cpu),int(sec)*10**9+int(ns.ljust(9,'0')),kind,int(nr),a)
direct=collections.Counter(rows(r/'syscalls-direct.txt'));remaining=direct.copy();n=0
for key in rows(r/'syscalls.txt'):
 assert remaining[key]>0,key;remaining[key]-=1;n+=1
result=dict(directSamples=sum(direct.values()),perfDecodedSamples=n,everyPerfDecodedSampleMatches=True,unresolvedByPerf=sum(remaining.values()),note='perf stopped at original type17 metadata error. Every sample it did decode matches direct binary fields exactly; remaining payloads decoded directly without symbol metadata.')
(r/'syscall-decoder-validation.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result))
