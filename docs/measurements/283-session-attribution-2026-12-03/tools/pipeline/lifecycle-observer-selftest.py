import os,mmap,struct,json,subprocess,signal
fd=os.memfd_create('coworkerd-lifecycle');cap=8<<20;size=64+2*(16+cap);os.ftruncate(fd,size);m=mmap.mmap(fd,size)
struct.pack_into('<QII',m,0,1,0x434c5743,cap)
record={'ordinaryServer':'threaded','copyThreads':1,'copyOwners':[{'instance':1,'cpuPermille':745}]};raw=json.dumps(record).encode();offset=64+16+cap
struct.pack_into('<QI',m,offset,2,len(raw));m[offset+16:offset+16+len(raw)]=raw
p=subprocess.Popen(['/evidence/lifecycle-observer',str(os.getpid())],stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
row=json.loads(p.stdout.readline());assert row['publication']==1 and row['lifecycle']==record
p.send_signal(signal.SIGTERM);out,err=p.communicate(timeout=5);assert p.returncode==0;stats=json.loads(err);assert stats['samples']==1 and stats['missedPublications']==0
print(json.dumps({'passed':True,'record':row,'summary':stats}))
