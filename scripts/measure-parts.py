#!/usr/bin/env python3
"""Write the measured times by which the checks are divided into parts.

usage: measure-parts.py LOG_DIRECTORY...

Each directory holds the unpacked logs of one green CI run:
  gh api repos/OWNER/REPOSITORY/actions/runs/RUN/logs > logs.zip
Writes tests/unit-seconds.json, the CTest cases of at least half a second, and tests/cluster/project-seconds.mjs,
each cluster project under the name of its first case, with its start and teardown. The median of the runs counts.
"""
import collections
import datetime
import json
import pathlib
import re
import statistics
import sys

CLUSTER_HEAD = '''\
// Seconds of each cluster project with its start and teardown, under the name of its first case. Written by
// scripts/measure-parts.py. run.mjs divides the projects by them.
export default '''


def lines(path):
    for line in path.read_text(encoding='utf-8-sig', errors='replace').splitlines():
        time, _, text = line.partition(' ')
        if re.fullmatch(r'\d{4}-\d\d-\d\dT[\d:.]+Z', time):
            yield datetime.datetime.fromisoformat(time[:26].rstrip('Z') + '+00:00').timestamp(), text


def cluster_projects(path):
    """From one `Preparing` line to the next, or to the end of the group."""
    started = first = None
    for time, text in lines(path):
        ended = text.startswith('Cluster run including setup and cleanup')
        if ended or text.startswith('Preparing ghcr.io/'):
            if first:
                yield first, time - started
            started, first = (None if ended else time), None
        elif started and not first and (match := re.match(r'PASS (\S+) \(', text)):
            first = match[1]


def main():
    unit, cluster = collections.defaultdict(list), collections.defaultdict(list)
    for directory in map(pathlib.Path, sys.argv[1:]):
        # The top level has one file for each job. The directories repeat them step by step.
        for path in directory.glob('*.txt'):
            if re.search(r'Cluster integration tests', path.name):
                for name, seconds in cluster_projects(path):
                    cluster[name].append(seconds)
            elif re.search(r'Linux .*unit', path.name):
                for _, text in lines(path):
                    if match := re.search(r'Test +#\d+: (\S+) \.* +Passed +([\d.]+) sec', text):
                        unit[match[1]].append(float(match[2]))
                    elif text.startswith('Total Test time'):
                        break
    if not unit or not cluster:
        raise SystemExit('No measured cases in these logs')
    root = pathlib.Path(__file__).parents[1]
    times = {name: statistics.median(values) for name, values in unit.items()}
    write(root / 'tests/unit-seconds.json', '', '\n',
          {name: round(time, 1) for name, time in times.items() if time >= 0.5})
    write(root / 'tests/cluster/project-seconds.mjs', CLUSTER_HEAD, ';\n',
          {name: round(statistics.median(values)) for name, values in cluster.items()})


def write(path, head, tail, times):
    path.write_text(head + json.dumps(dict(sorted(times.items())), indent=2) + tail)
    print(f'{path.name}: {len(times)} entries, {sum(times.values()) / 60:.0f} min')


if __name__ == '__main__':
    main()
