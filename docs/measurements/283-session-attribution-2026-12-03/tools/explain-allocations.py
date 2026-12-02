import collections,json,re,sys
from pathlib import Path
r=Path(sys.argv[1])
for d in sorted(r.iterdir()):
 if not (d/'allocations.json').exists() or not (d/'symbols.txt').exists():continue
 symbols={};pc=None
 for line in (d/'symbols.txt').read_text().splitlines():
  if re.fullmatch('0x[0-9a-f]+',line):pc=int(line,16);symbols[pc]=[]
  elif pc is not None and not re.search(r':(?:\?|\d+)(?:\s|$)',line) and line!='??':symbols[pc].append(line)
 data=json.loads((d/'allocations.json').read_text());out=[];categories=collections.Counter()
 for g in data['diff']:
  frames=[f for pc in data['stacks'][g['stack']] for f in symbols.get(pc,[])];text='\n'.join(frames)
  # Exclusive first match; the full frames remain available for auditing.
  category=next((name for name,pattern in [
   ('BufferedMessageStream',r'BufferedMessageStream'),
   ('HTTP bridge request',r'native::HttpBridge::request'),
   ('Native body/receipt transport',r'native::(?:BodyOutput|BodyReceiver|BulkTransport|MessageReceipt|HttpReplyStart|ReplyContext)'),
   ('Invocation/Channels JSON',r'JsonDoc::|decodeJson'),
   ('Native execution/session setup',r'ExecutionSession::open|RegisteredExecutionBootstrap::open|openShared|RuntimeConnection::open'),
   ('HTTP service and stream',r'HttpService|HttpServer|HttpClient|HttpInputStream|HttpOutputStream|HttpResponse|HttpRequest'),
   ('CapnProto RPC internals',r'capnp::(?:Rpc|LocalClient|ClientHook|Pipeline|CallContext|Capability|TwoParty)'),
   ('KJ promise/event/IO',r'kj::(?:_|Event|Promise|Unix|Async)'),
  ] if re.search(pattern,text)), 'Other/unresolved')
  categories[category]+=g['bytesDelta']
  out.append({**g,'KiBPerWait':g['bytesDelta']/96/1024,'category':category,'frames':frames})
 result={'requestedKiBPerWait':data['requestedKiBPerWait'],'exclusiveCategoriesKiBPerWait':{k:v/96/1024 for k,v in categories.items()},'groups':out,'classification':'First matching pattern in explain-allocations.py; allocation ownership grouping, not causal CPU attribution.'}
 assert abs(sum(categories.values())/96/1024-data['requestedKiBPerWait'])<1e-8
 (d/'allocation-stacks.json').write_text(json.dumps(result,indent=2)+'\n')
 print(d.name,json.dumps(result['exclusiveCategoriesKiBPerWait']))
