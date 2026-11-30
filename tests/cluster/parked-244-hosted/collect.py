import json
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path

HERE = Path(__file__).resolve().parent
REFERENCE = json.loads((HERE / 'inputs.json').read_text())
FILES = [line.split('  ', 1)[1] for line in (HERE / 'components.sha256').read_text().splitlines()]
REPO = 'coworkerd/coworkerd'
RUN, OUTPUT = int(sys.argv[1]), Path(sys.argv[2]).resolve()
WORKFLOW = '.github/workflows/parked-244-hosted.yml'


def gh(*args):
    return subprocess.check_output(['gh', *args], stdin=subprocess.DEVNULL, text=True)


def api(path):
    return json.loads(gh('api', f'repos/{REPO}/{path}'))


def write(name, contents):
    (OUTPUT / name).write_text(json.dumps(contents, indent=2) + '\n')


def read_jobs():
    run = api(f'actions/runs/{RUN}/attempts/1')
    assert run['id'] == RUN and run['run_attempt'] == 1 and run['path'] == WORKFLOW
    assert run['event'] == 'push' and run['head_branch'] == 'codex/244-parked-hosted'
    assert run['status'] == 'completed'
    write('run.json', run)
    return api(f'actions/runs/{RUN}/attempts/1/jobs?per_page=50')['jobs']


OUTPUT.mkdir(parents=True, exist_ok=True)
trials, projects, summaries, errors, job_receipts = {}, set(), {}, [], []
for job in read_jobs():
    match = re.fullmatch(r'Parked WebSocket repeats \(shard ([1-4])\)', job['name'])
    if not match:
        continue
    shard = int(match[1])
    if any(row['shard'] == shard for row in job_receipts):
        errors.append(f'duplicate job for shard {shard}')
        continue
    job_receipts.append({key: job[key] for key in ('id', 'conclusion', 'html_url')} | {'shard': shard})
    try:
        log = gh('run', 'view', str(RUN), '--repo', REPO, '--attempt', '1', '--job', str(job['id']), '--log')
        (OUTPUT / f'shard-{shard}.log').write_text(log)
        rows = [json.loads(line.split('#244-REPEAT ', 1)[1])
                for line in log.splitlines() if '#244-REPEAT {' in line]
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        errors.append(f'shard {shard} logs unavailable: {error}')
        continue
    inputs = [row for row in rows if row.get('type') == 'inputs']
    expected = dict(REFERENCE, type='inputs', shard=shard, run=RUN, attempt=1, perShard=64, lanes=2)
    if inputs != [expected] or not all(re.search(rf'\b{re.escape(name)}: OK\s*$', log, re.M) for name in FILES):
        errors.append(f'shard {shard} has no exact artifact and component proof')
        continue
    for row in (row for row in rows if row['type'] == 'trial'):
        number, project = row.get('number'), row.get('project')
        valid = (type(number) is int and (shard - 1) * 64 < number <= shard * 64 and number not in trials
                 and row.get('shard') == shard and row.get('attempt') == 1
                 and row.get('testCase') == 'websocket-parked-lifecycle'
                 and row.get('result') in ('pass', 'fail', 'environment-fail')
                 and re.fullmatch(r'[0-9a-f]{64}', row.get('logSha256', ''))
                 and (project is None or project not in projects))
        if row.get('result') == 'pass':
            valid = (valid and row.get('exit') == 0 and row.get('ran') and not row.get('timedOut')
                     and bool(re.fullmatch(r'coworkerd-test-[0-9a-f]+', project or '')))
        if not valid:
            errors.append(f'invalid trial {number} in shard {shard}')
            continue
        trials[number] = row
        if project:
            projects.add(project)
    summary = [row for row in rows if row['type'] == 'summary']
    if len(summary) == 1:
        summaries[shard] = summary[0]
    else:
        errors.append(f'shard {shard} has no unique summary')

counts = Counter(row['result'] for row in trials.values())
for shard in range(1, 5):
    s = Counter(row['result'] for row in trials.values() if row['shard'] == shard)
    expected = dict(type='summary', shard=shard, run=RUN, attempt=1,
                    passed=s['pass'], failed=s['fail'], environmentFailed=s['environment-fail'],
                    missing=64-sum(s.values()))
    if shard in summaries and summaries[shard] != expected:
        errors.append(f'shard {shard} summary disagrees with trial receipts')

missing = sorted(set(range(1, 257)) - trials.keys())
result = {'run': RUN, 'attempt': 1, 'reference': REFERENCE, 'passed': counts['pass'], 'failed': counts['fail'],
          'environmentFailed': counts['environment-fail'], 'missing': missing, 'jobs': job_receipts, 'errors': errors}
result['accepted'] = (not errors and not missing and result['passed'] == 256 and len(job_receipts) == 4
                      and all(row['conclusion'] == 'success' for row in job_receipts))
write('result.json', result)
write('trials.json', [trials[number] for number in sorted(trials)])
print(json.dumps(result, indent=2))
sys.exit(0 if result['accepted'] else 1)
