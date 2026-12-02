import pathlib,subprocess,sys
root=pathlib.Path(sys.argv[1])
for d in sorted(root.glob('trial-*/scheduler')):
 for name in ['sched','syscalls']:
  with (d/(name+'.txt')).open('w') as out,(d/(name+'-script.stderr')).open('w') as err:
   subprocess.run(['perf','script','--ns','-F','trace:comm,pid,tid,cpu,time,event,trace','-i',str(d/(name+'.data'))],stdout=out,stderr=err,check=True)
 print(d.name,str(d.parent),flush=True)
