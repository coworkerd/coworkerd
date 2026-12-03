import gzip,hashlib,json
from pathlib import Path
r=Path(__file__).parent
m=json.loads((r/'manifest.json').read_text())
for row in m['records']:
 b=(r/row['file']).read_bytes();assert hashlib.sha256(b).hexdigest()==row['sha256']
 records=json.loads(gzip.decompress(b));assert len(records)==100 and {x['run']for x in records}==set(range(1,101))
 for x in records:
  assert hashlib.sha256(x['log'].encode()).hexdigest()==x['logSha256']
  assert '1 test(s) passed' in x['log'] and '[ FAIL ]'not in x['log']
  assert '[ PASS ] threaded-server-test.c++:249:' in x['log']
 print(row['label'],row['variant'],'100/100')
assert m['fixedTestExit']==m['fixedWrapperExit']==0
