import os
import hashlib,json,shutil,subprocess
from pathlib import Path
r=Path(os.environ['COWORKERD_283_EVIDENCE'])
inputs=json.loads((r/'inputs.json').read_text())
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def git(p,*args):return subprocess.check_output(['git','-C',str(p),*args],text=True).strip()
for side,label,source in [('baseline','parent','workerd-283-stage-parent'),('candidate','after','workerd-283-stages')]:
 item=inputs[side];root=Path(os.environ['COWORKERD_283_KERNEL_'+label.upper()])
 assert git(root,'status','--porcelain')=='',source
 base=item['workerd'];assert git(root,'merge-base','HEAD',base)==base
 allowed={'src/workerd/api/global-scope.c++','src/workerd/io/BUILD.bazel','src/workerd/threaded/BUILD.bazel','src/workerd/threaded/threaded-server.c++','src/workerd/util/BUILD.bazel','src/workerd/util/cow283-stage.h','src/workerd/util/cow283-wire.h'}
 assert set(git(root,'diff','--name-only',base,'HEAD').splitlines())<=allowed
 commit=git(root,'rev-parse','HEAD');tree=git(root,'rev-parse','HEAD^{tree}')
 assert (r/f'kernel-cache-{label}/diagnostic-commit').read_text().strip()==commit
 binary=r/f'diagnostic-kernels/{label}/coworkerd-threaded';assert binary.is_file()
 for name,digest in item['binarySha256'].items():
  original=Path(item['kernel'] if name in ['workerd','coworkerd-threaded'] else item['bin'])/name
  assert sha(original)==digest,(name,'original drift')
 kernel=r/'stage-inputs'/side/'kernel';kernel.mkdir(parents=True,exist_ok=False)
 shutil.copy2(Path(item['kernel'])/'workerd',kernel/'workerd')
 shutil.copytree(Path(item['kernel'])/'allowlist',kernel/'allowlist')
 shutil.copy2(binary,kernel/'coworkerd-threaded')
 item['originalKernel']=item['kernel'];item['kernel']=str(kernel)
 item['originalThreadedSha256']=item['binarySha256']['coworkerd-threaded']
 item['binarySha256']['coworkerd-threaded']=sha(binary)
 patch=subprocess.check_output(['git','-C',str(root),'diff',base,commit,'--'])
 (r/'stage-inputs'/side/'diagnostic.patch').write_bytes(patch)
 item['diagnostic']={'source':str(root),'commit':commit,'tree':tree,'patchSha256':hashlib.sha256(patch).hexdigest(),'base':base,'toolchain':'same pinned Bazelisk/release/nostamp options; local ARM64 build with trusted default-branch action cache','sandbox':'off; original syscall lists copied, not a claim of diagnostic sandbox coverage'}
(r/'stage-inputs.json').write_text(json.dumps(inputs,indent=2)+'\n')
print(json.dumps(inputs,indent=2))
