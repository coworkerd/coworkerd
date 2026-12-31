#!/usr/bin/env python3
"""Require that the parts of a check ran every registered case exactly once, passed and not skipped or disabled.

usage: check-parts.py unit|cluster DIRECTORY

Each part leaves the full list of registered cases (all-*.txt) and what it ran: a JUnit report of CTest (unit-*.xml)
or the names on the `PASS` lines of the cluster runner (ran-*.txt). The comparison does not use the division itself.
"""
import collections
import os
import pathlib
import sys
import xml.etree.ElementTree as ET

# CTest registers these only with the pinned kernel at hand. Without them the full list itself would be short.
KERNEL_CASES = {
    'node-log-redaction', 'node-child-memory',
    'node-ordinary-websocket-endpoint', 'node-ordinary-admission-after-load',
    'node-ordinary-binding-during-drain',
    'node-threaded-durable-storage-lifecycle',
    'node-threaded-durable-process-memory', 'node-threaded-durable-process-heap',
    'node-threaded-durable-reset-progress',
    'node-threaded-durable-cpu-events', 'node-threaded-durable-rpc-cpu',
    'node-threaded-durable-rpc-events', 'node-threaded-durable-rpc-output-gate',
    'node-threaded-durable-launch', 'node-threaded-durable-home-reservation',
    'node-threaded-durable-warm-copies',
    'node-threaded-durable-load-cancel',
    'node-threaded-durable-http',
    'node-threaded-durable-http-isolation',
    'node-threaded-durable-http-output-gate',
    'node-threaded-durable-http-memory',
    'node-threaded-durable-group-refusal',
    'node-threaded-durable-http-overlap',
    'node-threaded-durable-placement', 'node-threaded-durable-queues',
    'node-threaded-durable-fd-limit', 'node-threaded-durable-memory-reservation',
}


def problems(expected, executed):
    """What keeps the executed cases from being each expected case once."""
    if not expected:
        yield 'no registered cases'
    registered, ran = collections.Counter(expected), collections.Counter(executed)
    for name in sorted(registered.keys() | ran.keys()):
        if registered[name] != 1:
            yield f'registered {registered[name]} times: {name}'
        elif ran[name] != 1:
            yield f'ran in no part: {name}' if not ran[name] else f'ran {ran[name]} times: {name}'


def main():
    kind, directory = sys.argv[1], pathlib.Path(sys.argv[2])
    lists = {path.name: path.read_text().split() for path in sorted(directory.glob('all-*.txt'))}
    errors, executed, parts = [], [], []
    if len({tuple(names) for names in lists.values()}) != 1:
        errors.append(f'expected the same full list from every part, found {len(lists)} lists: {", ".join(lists)}')
    if kind == 'unit':
        for path in sorted(directory.glob('unit-*.xml')):
            cases = ET.parse(path).getroot().findall('.//testcase')
            executed += [case.get('name') for case in cases]
            parts.append(len(cases))
            for case in cases:
                # CTest writes `run` for a case that ran and passed, and `disabled` for one that never started.
                bad = [tag for tag in ('failure', 'error', 'skipped') if case.find(tag) is not None]
                if bad or case.get('status') != 'run':
                    errors.append(f'{", ".join(bad) or "status " + str(case.get("status"))}: {case.get("name")}')
    elif kind == 'cluster':
        for path in sorted(directory.glob('ran-*.txt')):
            names = path.read_text().split()
            executed += names
            parts.append(len(names))
    else:
        raise SystemExit(__doc__)
    if len(parts) != len(lists):
        errors.append(f'{len(lists)} full lists but {len(parts)} results')
    expected = max(lists.values(), key=len, default=[])
    errors += problems(expected, executed)
    if kind == 'unit' and os.environ.get('RUNNER_OS') == 'Linux':
        errors += [f'not registered, a kernel case: {name}' for name in sorted(KERNEL_CASES - set(expected))]
    summary = f'{kind}: {len(expected)} cases registered, {len(executed)} ran in {len(parts)} parts ({parts})'
    if errors:
        summary += f', {len(errors)} problems:\n' + '\n'.join(errors)
    else:
        summary += ', each exactly once.'
    print(summary)
    if output := os.environ.get('GITHUB_STEP_SUMMARY'):
        with open(output, 'a') as step:
            step.write(summary.replace('\n', '\n- ') + '\n\n')
    if errors:
        raise SystemExit(1)


if __name__ == '__main__':
    main()
