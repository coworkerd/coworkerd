#!/usr/bin/env python3
"""Build and run one of several parts of the unit and component tests.

usage: unit-tests.py programs BUILD_DIRECTORY INDEX/COUNT
       unit-tests.py run BUILD_DIRECTORY INDEX/COUNT RESULT_DIRECTORY

`programs` prints the programs that the cases of the part start: these are the targets to build in the configured
build directory. `run` runs the cases and leaves the names of every registered case (all-INDEX.txt) and the JUnit report
(unit-INDEX.xml) in the result directory. scripts/check-parts.py compares the two over all parts.

The cases of one test program stay together, so that program is built once. The cost of a program is the measured time
of its cases in tests/unit-seconds.json, written by scripts/measure-parts.py, and an allowance for building it. The
costliest goes first to the part with the least so far, so a new case has a part without being listed anywhere.
"""
import collections
import json
import pathlib
import re
import subprocess
import sys

CUSTOM = 'CTestCustom.cmake'
MARK = '# Written by scripts/unit-tests.py for one run of one part.'
# tests/unit-seconds.json leaves out the cases below half a second.
UNLISTED_SECONDS = 0.1
BUILD_SECONDS = 4
# The two largest builds get different parts. The last part also runs the check of the durable log on S3, which starts
# the second of them.
LARGE = {'daemons': {'coworkerd', 'coworkerd-apiserver'}, 'durable log': {'coworkerd-durable-channel-test'}}
LARGE_BUILD_SECONDS = 80


def registered(build):
    """The programs that each registered case names in its command, by case name."""
    path = re.escape(str(build)) + r'/(coworkerd[\w-]*)'
    cases = {}
    for line in (build / 'CTestTestfile.cmake').read_text().splitlines():
        if match := re.match(r'add_test\(\s*(?:\[=\[(.+?)\]=\]|"([^"]+)"|([^\s")]+))\s', line):
            cases[match[1] or match[2] or match[3]] = tuple(sorted(set(re.findall(path, line))))
    return cases


def divide(cases, seconds, count):
    """One list of case names for each part."""
    groups = collections.defaultdict(list)
    for name, programs in cases.items():
        shared = next((group for group, known in LARGE.items() if known & set(programs)), None)
        # A case that starts no built program can go anywhere.
        groups[shared or programs or name].append(name)
    cost = {group: sum(seconds.get(name, UNLISTED_SECONDS) for name in names)
            + (LARGE_BUILD_SECONDS if group in LARGE else BUILD_SECONDS * isinstance(group, tuple))
            for group, names in groups.items()}
    parts, loads = [[] for _ in range(count)], [0] * count
    large = [group for group in LARGE if group in groups]
    for group in large + sorted(groups.keys() - LARGE.keys(), key=lambda group: (-cost[group], str(group))):
        part = loads.index(min(loads))
        parts[part] += groups[group]
        loads[part] += cost[group]
    return parts


def run(build, index, names, own, results):
    """Run the cases of the part. CTest leaves out the others by a file that exists only for as long as it runs."""
    results.mkdir(parents=True, exist_ok=True)
    (results / f'all-{index}.txt').write_text(''.join(name + '\n' for name in names))
    others = ''.join(f'  [=[{name}]=]\n' for name in names if name not in own)
    custom = build / CUSTOM
    try:
        custom.write_text(f'{MARK}\nset(CTEST_CUSTOM_TESTS_IGNORE\n{others})\n')
        return subprocess.run(['ctest', '--test-dir', build, '--output-on-failure', '--no-tests=error',
                               '--output-junit', results / f'unit-{index}.xml']).returncode
    finally:
        custom.unlink()


def main():
    if len(sys.argv) != {'programs': 4, 'run': 5}.get(sys.argv[1] if len(sys.argv) > 1 else None):
        raise SystemExit(__doc__)
    build = pathlib.Path(sys.argv[2]).resolve()
    index, count = map(int, sys.argv[3].split('/'))
    if not 1 <= index <= count:
        raise SystemExit('expected INDEX/COUNT')
    if (custom := build / CUSTOM).exists():
        # A run that was killed leaves its own file. Any other one belongs to somebody else.
        if not custom.read_text().startswith(MARK):
            raise SystemExit(f'{custom} was not written by this script. It would change which cases run.')
        custom.unlink()
    listing = json.loads(subprocess.run(['ctest', '--test-dir', build, '--show-only=json-v1'],
                                        check=True, capture_output=True, text=True).stdout)
    names = [test['name'] for test in listing['tests']]
    cases = registered(build)
    if sorted(names) != sorted(cases):
        raise SystemExit('The registered cases differ from the listing of CTest: '
                         + ', '.join(sorted(set(names) ^ set(cases))))
    seconds = json.loads((pathlib.Path(__file__).parents[1] / 'tests/unit-seconds.json').read_text())
    own = set(divide(cases, seconds, count)[index - 1])
    print(f'Part {index} of {count}: {len(own)} of {len(names)} cases, '
          f'{sum(seconds.get(name, UNLISTED_SECONDS) for name in own):.0f} s measured', file=sys.stderr, flush=True)
    if sys.argv[1] == 'run':
        raise SystemExit(run(build, index, names, own, pathlib.Path(sys.argv[4]).resolve()))
    print('\n'.join(sorted({program for name in own for program in cases[name]})))


if __name__ == '__main__':
    main()
