#!/usr/bin/env python3
import datetime, fcntl, json, os, subprocess, sys, threading, time
from pathlib import Path
from zoneinfo import ZoneInfo
root=Path(__file__).resolve().parent
shared=root.parent.parent
label=sys.argv[1]; command=sys.argv[2:]
out=root/label; out.mkdir(exist_ok=False)
now=lambda:datetime.datetime.now(ZoneInfo('Asia/Shanghai')).isoformat()
lock=(shared/'timing-window.lock').open('a')
try: fcntl.flock(lock, fcntl.LOCK_EX|fcntl.LOCK_NB)
except BlockingIOError:
 (out/'blocked.json').write_text(json.dumps({'at':now(),'reason':'timing lock busy'}));sys.exit(75)
state={'owner':'cow-b-317','issue':317,'pid':os.getpid(),'started':now(),'status':'active','resource':label,'output':str(out)}
def mark():
 tmp=shared/'timing-window.317.tmp';tmp.write_text(json.dumps(state,indent=2)+'\n');tmp.replace(shared/'timing-window.json')
mark();stop=threading.Event()
def monitor():
 with (out/'containers.jsonl').open('a') as f:
  while not stop.is_set():
   start=now()
   try:
    r=subprocess.run(['docker','stats','--no-stream','--format','{{json .}}'],capture_output=True,text=True,timeout=20)
    row={'start':start,'end':now(),'exit':r.returncode,'stdout':r.stdout,'stderr':r.stderr}
   except Exception as e: row={'start':start,'error':str(e)}
   f.write(json.dumps(row)+'\n');f.flush();stop.wait(3)
t=threading.Thread(target=monitor,daemon=True);t.start()
events=(out/'events.jsonl').open('a')
def event(kind,**kwargs):events.write(json.dumps({'at':now(),'kind':kind,**kwargs})+'\n');events.flush()
code=1
try:
 event('start',command=command)
 with (out/'output.log').open('w') as log:
  p=subprocess.Popen(command,stdout=log,stderr=subprocess.STDOUT)
  event('child',pid=p.pid);code=p.wait()
 event('exit',exit=code)
finally:
 stop.set();t.join(timeout=25)
 state.update(status='released',finished=now(),exit=code);mark()
 (out/'exit').write_text(str(code)+'\n');event('released');events.close()
 fcntl.flock(lock,fcntl.LOCK_UN)
sys.exit(code)
