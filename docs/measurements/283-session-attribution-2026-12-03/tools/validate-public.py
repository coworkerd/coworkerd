import gzip,hashlib,json,subprocess,sys,tempfile
from pathlib import Path
p=Path(sys.argv[1]);v=Path(tempfile.mkdtemp(prefix='283-public-validation-'));manifest=json.loads((p/'artifact-provenance.json').read_text());results=[]
for item in manifest:
 f=p/item['published'];data=f.read_bytes();assert hashlib.sha256(data).hexdigest()==item['publishedSha256']
 if f.suffix=='.gz':data=gzip.decompress(data)
 if 'decodedSha256' in item:assert hashlib.sha256(data).hexdigest()==item['decodedSha256']
 rel=Path(item['published']);rel=rel.with_suffix('') if rel.suffix=='.gz' else rel
 target=v/rel;target.parent.mkdir(parents=True,exist_ok=True);target.write_bytes(data)
 try:assert ('/' + 'Users/') not in data.decode(),str(f)
 except UnicodeDecodeError:pass

def run(script,*args,fail=False):
 proc=subprocess.run([sys.executable,str(v/'tools'/script),*[str(x) for x in args]],capture_output=True,text=True)
 assert (proc.returncode!=0)==fail,(script,args,proc.stdout[-1000:],proc.stderr[-2000:]);results.append({'script':script,'arguments':[str(x).replace(str(v),'SCRATCH') for x in args],'exit':proc.returncode,'expectedFailure':fail})
raw=v/'raw'
for name in ['switch-parent-local-targeted','switch-parent-local-1']:run('summarize.py',raw/name)
for d in sorted(raw.glob('modern-*')):
 if (d/'readings.jsonl').exists():run('parse-modern.py',d,fail=d.name=='modern-baseline-slow-1')
run('parse-node-heaps.py',raw)
for d in sorted(raw.glob('resident-*-3')):run('parse-resident.py',d)
run('summarize-cpu.py',raw/'after-cpu-fp/cpu-1');run('summarize-scheduling.py',raw/'after-cpu-fp/cpu-1')
run('explain-allocations.py',raw);run('measurement-tables.py',raw)
assert json.loads((raw/'memory-summary.json').read_text())==json.loads((p/'metadata/memory-summary.json').read_text())
for d in sorted(raw.iterdir()):
 for name in ['allocations.json','residency.json','allocation-stacks.json','summary.json']:
  original=p/'raw'/d.name/name;compressed=Path(str(original)+'.gz');regenerated=d/name
  if regenerated.exists() and (original.exists() or compressed.exists()):
   data=original.read_bytes() if original.exists() else gzip.decompress(compressed.read_bytes())
   assert json.loads(data)==json.loads(regenerated.read_text()),str(regenerated)
# Static parse checks only; no workloads or builds.
for f in sorted((v/'tools').glob('*.mjs')):
 proc=subprocess.run(['node','--check',str(f)],capture_output=True,text=True);assert proc.returncode==0,(f,proc.stderr)
(p/'validation.json').write_text(json.dumps({'manifestFilesVerified':len(manifest),'pathScan':'no runner home paths in public text','recomputedResultsEqual':True,'nodeHelperParseChecks':'passed','checks':results},indent=2)+'\n')
print('validated',len(manifest),'files;',len(results),'recomputations; scratch',v)
