import json,sys,time
from pathlib import Path
pids=sys.argv[1].split(',');end=time.monotonic()+float(sys.argv[3])
with open(sys.argv[2],'w') as output:
 while time.monotonic()<end:
  rows=[];at=time.monotonic_ns()
  for pid in pids:
   try: tasks=list((Path('/proc')/pid/'task').iterdir())
   except FileNotFoundError:continue
   for task in tasks:
    try:
     stat=(task/'stat').read_text();fields=stat[stat.rfind(')')+2:].split()
     status=(task/'status').read_text().splitlines()
     rows.append({'pid':int(pid),'tid':int(task.name),'state':fields[0],'utime':int(fields[11]),'stime':int(fields[12]),'start':fields[19],
      'wchan':(task/'wchan').read_text().strip(),'schedstat':(task/'schedstat').read_text().split(),
      'switches':{line.split(':')[0]:int(line.split(':')[1]) for line in status if 'ctxt_switches:' in line}})
    except (FileNotFoundError,ProcessLookupError):pass
  output.write(json.dumps({'monoNs':at,'rows':rows})+'\n');output.flush();time.sleep(.05)
