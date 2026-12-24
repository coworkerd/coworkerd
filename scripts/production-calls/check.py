"""Check header declarations against the symbols kept by the linker."""
from collections import defaultdict
from pathlib import Path
import json
import os
import re
import shlex
import subprocess
import sys

DAEMONS = {'coworkerd', 'coworkerd-apiserver'}
ROOT = Path(__file__).resolve().parents[2]


def inventory(build, headers):
    # A declaration can have many link names (templates, constructors).
    # The reverse is unsafe: overloads can have identical printed names.
    functions = defaultdict(set)
    labels = {}
    included = set()
    for report in (build / 'CMakeFiles').rglob('*.o.calls'):
        with report.open() as source:
            for line in source:
                path, *fields = line.rstrip('\n').split('\t')
                path = os.path.normpath(path)
                if path not in headers:
                    continue
                included.add(path)
                if fields:
                    row, column, name, *names = fields
                    key = headers[path], int(row), int(column)
                    functions[key].update(names)
                    labels[key] = min(labels.get(key, name), name, key=len)
    if not functions:
        raise ValueError('no header declarations found')
    return functions, labels, headers.keys() - included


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
    functions, labels, absent = inventory(build, headers)
    if absent:
        # A new header may have no includer at all. Visit it separately,
        # using the node's include paths. Never link those objects.
        commands = json.loads((build / 'compile_commands.json').read_text())
        command = next(c for c in commands if c['file'] == str(ROOT / 'node/main.c++'))
        for i, path in enumerate(sorted(absent)):
            args = shlex.split(command['command'])
            args[args.index('-o') + 1] = f'CMakeFiles/unused{i}.o'
            n = args.index(command['file'])
            args[n:n+1] = ['-x', 'c++', '-Wno-pragma-once-outside-header', path]
            subprocess.run(args, cwd=build, check=True)
        functions, labels, absent = inventory(build, headers)
        if absent:
            raise ValueError(f'no compiler inventory for {sorted(absent)}')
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
    return states, absent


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


def check(states, files, is_open=open_issue):
    marks, errors = {}, []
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
            errors.append(f'{where}: {state}')
    for (path, line), number in marks.items():
        errors.append(f'{path}:{line}: no declaration for #{number}')
    for number in sorted(issues):
        if not is_open(number):
            errors.append(f'#{number} is not an open issue')
    return errors


if __name__ == '__main__':
    headers = [p for directory in ('node', 'apiserver', 'common') for p in Path(directory).rglob('*.h')]
    states, absent = declarations(Path(sys.argv[1]), headers)
    states.update(exports())
    files = headers + [Path('cli/adapter.mjs'), *Path('runtime').glob('*.js')]
    errors = check(states, {p: p.read_text() for p in files})
    for error in errors:
        print(error)
    sys.exit(bool(errors or absent))
