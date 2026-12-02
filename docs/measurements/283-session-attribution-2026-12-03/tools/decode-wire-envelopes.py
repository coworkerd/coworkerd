import pathlib,subprocess,json,re,sys
root=pathlib.Path(sys.argv[1]);tool=sys.argv[2]
for directory in root.glob('*-stage-records/decoded-wire/*'):
 if not directory.is_dir():continue
 frames=json.loads((directory/'frames.json').read_text());out=[]
 for frame in frames:
  path=directory/('%05d.bin'%frame['index'])
  envelope=json.loads(subprocess.check_output([tool,str(path)]))
  identities=[x.decode() for x in re.findall(rb'"invocationId"\s*:\s*"([^"]+)"',path.read_bytes())]
  out.append({**frame,'envelope':envelope,'descriptorInvocationIds':identities})
 (directory/'envelopes.json').write_text(json.dumps(out,indent=2)+'\n')
print('All captured RPC envelopes decoded')
