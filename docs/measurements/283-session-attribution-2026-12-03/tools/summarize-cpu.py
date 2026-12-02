import collections,json,re,sys
from pathlib import Path
root=Path(sys.argv[1]);text=(root/'stacks.txt').read_text()
header=re.compile(r'^(\S+)\s+(\d+)\s+([\d.]+):\s+(\d+) cpu-clock:')
samples=[];current=None
for line in text.splitlines():
 m=header.match(line)
 if m:
  current={'comm':m[1],'tid':int(m[2]),'time':float(m[3]),'period':int(m[4]),'frames':[]};samples.append(current)
 elif line.startswith('\t') and current is not None:current['frames'].append(line.strip())
patterns={
 'JSON parsing/encoding':['JsonCodec','decodeJson','JsonDoc::','Parser::','Input::advance'],
 'native HTTP bridge':['native::HttpBridge::','native::BodyOutput::','native::BodyReceiver::','native::SocketContext::'],
 'native execution open':['NativeExecutionSession','ExecutionSession::open','openShared','RuntimeConnection::open'],
 'CapnProto RPC dispatch':['capnp::RpcSystem','capnp::RpcConnectionState','capnp::LocalClient::'],
 'allocation/free':['tcmalloc::','operator new','operator delete','calloc'],
 'RPC stream reads':['tryReadMessage','AsyncIoMessageStream','ReadMessage'],
 'RPC stream writes':['writeMessages','writeMessage','UnixAsyncIoStream::write'],
 'logging':['AsyncLog::','basic_ostream'],
 'mutex/futex call paths':['mutex::lock','pthread_mutex','futex_wait'],
}
out={}
for comm in sorted({s['comm'] for s in samples}):
 group=[s for s in samples if s['comm']==comm];total=len(group);hits={k:sum(any(any(p in f for p in pats) for f in s['frames']) for s in group) for k,pats in patterns.items()}
 resolved=sum(any('/opt/coworkerd/bin/' in f and '[unknown]' not in f for f in s['frames']) for s in group)
 leaf=collections.Counter(s['frames'][0].split(' ',1)[1] if s['frames'] else '[empty]' for s in group)
 out[comm]={'samples':total,'resolvedApplicationStackSamples':resolved,'inclusiveOverlappingCategories':{k:{'samples':v,'percent':100*v/total} for k,v in hits.items()},'topLeaf':leaf.most_common(15)}
result={'samples':len(samples),'groups':out,'note':'Categories overlap; percentages are within each comm, not additive; kernel symbols unresolved.'}
(root/'cpu-summary.json').write_text(json.dumps(result,indent=2)+'\n')
print(json.dumps({k:{x:y for x,y in v.items() if x!='topLeaf'} for k,v in out.items()},indent=2))
