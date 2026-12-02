import copy,hashlib,json,shutil,subprocess
from pathlib import Path
r=Path(__file__).parent
original=json.loads((r/'inputs.json').read_text())
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def make(label,originalSide,checkout):
 d=copy.deepcopy(original[originalSide]); artifact=r/'node-experiments'/label
 bins=artifact/'bin';bins.mkdir()
 for name in ['coworkerd-apiserver','coworkerd-launcher']:
  shutil.copy2(Path(d['bin'])/name,bins/name)
 shutil.copy2(artifact/'coworkerd',bins/'coworkerd')
 d['bin']=str(bins);d['checkout']=checkout
 d['diagnostic']={'label':label,'source':(artifact/'source.txt').read_text().splitlines(),
 'patchSha256':sha(artifact/'diagnostic.patch') if (artifact/'diagnostic.patch').exists() else None,
 'compilerCacheSha256':sha(artifact/'CMakeCache.txt')}
 for name in ['coworkerd','coworkerd-apiserver','coworkerd-launcher']:d['binarySha256'][name]=sha(bins/name)
 return d
variants={
 'after-control':make('after-control','candidate','/runner/codes/coworkerd-283-after'),
 'after-buffered':make('after-buffered','candidate','/runner/codes/coworkerd-283-buffered'),
 'parent-one-copy':make('parent-one-copy','baseline','/runner/codes/coworkerd-283-stage-parent'),
 'after-one-copy':make('after-one-copy','candidate','/runner/codes/coworkerd-283-stage-after')}
(r/'node-experiments/variants.json').write_text(json.dumps(variants,indent=2)+'\n')
for label,a,b,fixed in [('buffered-abba-1','after-control','after-buffered',False),('one-copy-abba-1','parent-one-copy','after-one-copy',True)]:
 out=r/label;out.mkdir()
 inputs={'clientImage':original['clientImage'],'harnessRoot':original['harnessRoot'],'baseline':variants[a],'candidate':variants[b],'fixedCopy':fixed}
 (out/'inputs.json').write_text(json.dumps(inputs,indent=2)+'\n')
 shutil.copy2(r/'client-experiments.mjs',out/'client.mjs')
 shutil.copy2(r/'http-experiments.mjs',out/'http-experiments.mjs')
 shutil.copy2(r/'probe-accounting.mjs',out/'probe-accounting.mjs')
 shutil.copy2(r/'EXPERIMENT-PROTOCOL.md',out/'EXPERIMENT-PROTOCOL.md')
