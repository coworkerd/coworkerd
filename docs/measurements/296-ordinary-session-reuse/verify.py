import hashlib
import json
from pathlib import Path

root = Path(__file__).parent
summary = json.loads((root / 'summary.json').read_text())
for run in summary['runs']:
    label = run['label']
    assert hashlib.sha256((root / (label + '.mjs')).read_bytes()).hexdigest() == run['fixtureSha256']
    data = json.loads((root / (label + '.json')).read_text())
    assert data['exit'] == run['exit']
    for row in data['rounds']:
        peaks = {}
        both_active = False
        for sample in row['samples']:
            copies = [copy for copy in sample['residentWorkers']
                      if copy['workerId'] == 'stateless-cpu-growth/busy']
            both_active |= sum(copy['active'] > 0 for copy in copies) >= 2
            for owner in sample['copyOwners']:
                key = str(owner['instance'])
                peaks[key] = max(peaks.get(key, 0), owner['cpuPermille'])
        assert peaks == row['peaks'] and both_active == row['bothActive']
    assert [{k: v for k, v in row.items() if k != 'samples'} for row in data['rounds']] == run['rounds']
original, fixed = summary['runs'][-2:]
assert original['fixtureSha256'] == fixed['fixtureSha256']
assert original['exit'] == 1 and original['rounds'][0]['statuses']['503'] > 0
assert fixed['exit'] == 0 and len(fixed['rounds']) == 2
for row in fixed['rounds']:
    assert set(row['statuses']) == {'200'} and row['statuses']['200'] > 0
    assert row['bothActive']
    assert sum(peak >= 700 for peak in row['peaks'].values()) >= 2
print('Six retained runs verified; identical final fixture fails before and passes after.')
