"""Check header declarations against the symbols kept by the linker."""
from collections import Counter, defaultdict
from pathlib import Path
import json
import os
import re
import subprocess
import sys

DAEMONS = {'coworkerd', 'coworkerd-apiserver'}
ROOT = Path(__file__).resolve().parents[2]


def inputs(build, targets):
    paths = subprocess.check_output(['ninja', '-C', build, '-t', 'inputs', *sorted(targets)], text=True)
    reports = {build / (p + '.calls') for p in paths.splitlines() if p.endswith(('.c++.o', '.cc.o', '.cpp.o', '.cxx.o'))}
    if not reports:
        raise ValueError(f'no C++ inputs to {sorted(targets)}')
    return reports


def inventory(build, headers):
    # A declaration can have many link names (templates, constructors).
    # The reverse is unsafe: overloads can have identical printed names.
    functions = defaultdict(set)
    labels = {}
    included = set()
    # Only declarations actually seen in a daemon build enter the check.
    # A test may contribute additional template instantiations, but never
    # a new declaration (including a helper under a test-only #ifdef).
    production = inputs(build, DAEMONS)
    tests = inputs(build, {'check'}) - production
    for report in [*sorted(production), *sorted(tests)]:
        with report.open() as source:
            for line in source:
                path, *fields = line.rstrip('\n').split('\t')
                path = os.path.normpath(path)
                if path not in headers:
                    continue
                if report in production:
                    included.add(headers[path])
                if fields:
                    row, column, name, *names = fields
                    key = headers[path], int(row), int(column)
                    if report in tests and key not in functions:
                        continue
                    functions[key].update(names)
                    labels[key] = min(labels.get(key, name), name, key=len)
    if not functions:
        raise ValueError('no header declarations found')
    return functions, labels, included


def symbols(build, targets, wanted):
    result = set()
    for target in sorted(targets):
        data = subprocess.check_output([os.getenv('NM', 'llvm-nm'), '--defined-only',
                                        '--format=just-symbols', build / target], text=True)
        names = set(data.splitlines())
        if not names.intersection({'main', '_main'}):
            raise ValueError(f'{target}: missing main symbol')
        result.update(wanted.intersection(names))
    return result


def declarations(build, files):
    headers = {str(ROOT / p): p for p in files}
    functions, labels, included = inventory(build, headers)
    targets = set((build / 'targets').read_text().splitlines())
    if not targets > DAEMONS:
        raise ValueError('need both daemons and the test targets')
    wanted = set().union(*functions.values())
    live = symbols(build, DAEMONS, wanted)
    tests = symbols(build, targets - DAEMONS, wanted)
    counts = defaultdict(int)
    states = {}
    for key, names in sorted(functions.items()):
        state = 'production' if names & live else 'test only' if names & tests else 'unused'
        states[key] = (labels[key], state)
        counts[state] += 1
    print(f'{len(targets)} executables, {len(states)} declarations, {dict(counts)}', file=sys.stderr)
    return states, included


def open_issue(number):
    repo = os.environ.get('GITHUB_REPOSITORY', 'coworkerd/coworkerd')
    issue = json.loads(subprocess.check_output(['gh', 'api', f'repos/{repo}/issues/{number}']))
    return issue['state'] == 'open' and 'pull_request' not in issue


def exports():
    result = {}
    command = ['node', Path(__file__).with_name('exports.mjs')]
    for line in subprocess.check_output(command, text=True).splitlines():
        path, row, col, name, used = json.loads(line)
        result[Path(path), row, col] = (name, 'production' if used else 'unused export')
    if not result:
        raise ValueError('no production exports')
    return result


def check(states, files, expected, is_open=open_issue):
    marks, missing, errors = {}, [], []
    measured = Counter()
    for path, source in files.items():
        for index, line in enumerate(source.splitlines(), 1):
            if '// not yet used' not in line:
                continue
            match = re.search(r'// not yet used: #([1-9]\d*)\s*$', line)
            target = index + int(line.lstrip().startswith('//'))
            if not match or (path, target) in marks:
                errors.append(f'{path}:{index}: malformed or duplicate exception')
            else:
                marks[path, target] = match[1]
    issues = set()
    for (path, row, col), (name, state) in sorted(states.items()):
        issue = marks.pop((path, row), None)
        where = f'{path}:{row}:{col}: {name}'
        if issue:
            issues.add(issue)
            if state == 'production':
                errors.append(f'{where}: stale exception #{issue}')
        elif state != 'production':
            missing.append(f'{where}: {state}')
            measured[f'{path} {name}'] += 1
    for (path, line), number in marks.items():
        errors.append(f'{path}:{line}: no declaration for #{number}')
    for number in sorted(issues):
        if not is_open(number):
            errors.append(f'#{number} is not an open issue')
    if len(missing) != len(expected):
        direction = 'above' if len(missing) > len(expected) else 'below'
        errors.append(f'{len(missing)} without a production caller, {direction} the recorded count of {len(expected)}')
    if expected != sorted(expected):
        errors.append('limit.txt must be sorted by path and name')
    # Overloads can share a printed name. Keep their multiplicity.
    recorded = Counter(expected)
    for entry in sorted((measured - recorded).elements()):
        errors.append(f'new missing caller: {entry}')
    for entry in sorted((recorded - measured).elements()):
        errors.append(f'no longer measured: {entry}')
    return missing, errors


if __name__ == '__main__':
    headers = [p for directory in ('node', 'apiserver', 'common') for p in Path(directory).rglob('*.h')]
    states, included = declarations(Path(sys.argv[1]), headers)
    states.update(exports())
    files = [*included, Path('cli/adapter.mjs'), *Path('runtime').glob('*.js')]
    expected = Path(__file__).with_name('limit.txt').read_text().splitlines()
    missing, errors = check(states, {p: p.read_text() for p in files}, expected)
    for entry in missing + errors:
        print(entry)
    print(f'{len(missing)} without a production caller ({len(expected)} recorded)')
    sys.exit(bool(errors))
