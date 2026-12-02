import json,os,pathlib,signal,subprocess,sys,time
root=pathlib.Path('/profiles');init,nodeNs,childNs=map(int,sys.argv[1:]);ns=os.readlink(f'/proc/{init}/ns/pid')
def mapping():
 rows=[]
 for p in pathlib.Path('/proc').iterdir():
  if not p.name.isdigit():continue
  try:
   if os.readlink(p/'ns/pid')!=ns:continue
   for t in (p/'task').iterdir():
    st=(t/'status').read_text();nspid=next(x for x in st.splitlines() if x.startswith('NSpid:')).split()[1:]
    fds={}
    if t.name==p.name:
     for fd in (p/'fd').iterdir():
      try:fds[fd.name]=os.readlink(fd)
      except OSError:pass
    rows.append(dict(pid=int(p.name),tid=int(t.name),nspid=list(map(int,nspid)),name=(t/'comm').read_text().strip(),fds=fds))
  except (FileNotFoundError,ProcessLookupError,PermissionError):pass
 return rows
rows=mapping();(root/'host-map-before.json').write_text(json.dumps(rows,indent=2));hosts={nsid:next(x['pid'] for x in rows if x['tid']==x['pid'] and x['nspid'][-1]==nsid) for nsid in [nodeNs,childNs]};(root/'targets.json').write_text(json.dumps(dict(node=hosts[nodeNs],child=hosts[childNs],nodeNs=nodeNs,childNs=childNs)))
subprocess.run(['mkdir','-p','/tmp/cow283-trace'],check=True);subprocess.run(['mount','-t','tracefs','tracefs','/tmp/cow283-trace'],check=True)
commands=[['perf','record','-a','--clockid','mono','-m','32M','-e','sched:sched_switch','-e','sched:sched_wakeup','-e','sched:sched_process_fork','-o',str(root/'sched.data'),'--','sleep','12'],['perf','record','-p',','.join(map(str,hosts.values())),'--clockid','mono','-m','32M','-e','raw_syscalls:sys_enter','-e','raw_syscalls:sys_exit','-o',str(root/'syscalls.data'),'--','sleep','12']]
(root/'commands.json').write_text(json.dumps(commands,indent=2));processes=[];logs=[]
try:
 for i,cmd in enumerate(commands):
  log=(root/f'perf-{i}.stderr').open('w');logs.append(log);processes.append(subprocess.Popen(cmd,stdout=log,stderr=log))
 time.sleep(.4);assert all(p.poll() is None for p in processes)
 (root/'ready').write_text(str(time.monotonic_ns()));deadline=time.monotonic()+20
 while not (root/'stop').exists() and time.monotonic()<deadline:
  assert all(p.poll() is None for p in processes);time.sleep(.05)
 assert (root/'stop').exists(),'capture deadline exceeded'
 (root/'host-map-after.json').write_text(json.dumps(mapping(),indent=2))
 for p in processes:assert p.wait(timeout=20)==0
finally:
 for p in processes:
  if p.poll() is None:p.send_signal(signal.SIGTERM)
 for p in processes:p.wait(timeout=10)
 for log in logs:log.close()
(root/'exits.json').write_text(json.dumps([p.returncode for p in processes]));assert all(p.returncode==0 for p in processes)
for name in ['sched','syscalls']:
 with (root/(name+'.txt')).open('w') as out,(root/(name+'-script.stderr')).open('w') as err:
  subprocess.run(['perf','script','--ns','-F','trace:comm,pid,tid,cpu,time,event,trace','-i',str(root/(name+'.data'))],stdout=out,stderr=err,check=True)
(root/'complete').write_text(str(time.monotonic_ns()))
