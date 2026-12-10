#!/usr/bin/env python3
"""Recompute the published observation and stack tables; Python 3.9+, no dependencies."""
import collections
import gzip
import hashlib
import json
import pathlib
import re

ROOT = pathlib.Path(__file__).resolve().parent
PATTERN = re.compile(r'^\s*(.+?)\s+(\d+)/(\d+)\s+([\d.]+):\s+(\d+) cpu-clock:')
ROLES = {7: 'node', 44: 'ordinary', 83: 'durable'}
# Inclusive searches are independent. In particular, JSON is part of Cap'n Proto.
# These columns must not be added together or converted to CPU savings.
GROUPS = {
    'capnp': r'capnp::',
    'json': r'JsonCodec|Parser::|encodeDescriptor',
    'allocation': r'tcmalloc|operator new|malloc|free',
    'http': r'HttpClient|HttpServer|HttpService',
    'binding': r'openBinding|NodeBindingDispatcher|BindingRpcService|BindingBootstrap',
    'refresh': r'Impl::refresh',
    'waitpid': r'waitpid|wait4|Impl::reap',
    'clock': r'clock_gettime|nowNs|nowCpu|CpuClock|monotonicTime|leaseClock',
}


def summarize():
    for name, digest in json.loads((ROOT / 'sha256.json').read_text()).items():
        assert hashlib.sha256((ROOT / name).read_bytes()).hexdigest() == digest, name
    observations = json.loads((ROOT / 'observations.json').read_text())
    with gzip.open(ROOT / 'latencies.json.gz', 'rt') as f:
        latencies = json.load(f)
    for run, windows in observations.items():
        for label, window in windows.items():
            values = sorted(latencies[run][label])
            assert len(values) == window['count']
            for key, fraction in [('p50', .5), ('p95', .95), ('p99', .99)]:
                expected = values[min(len(values) - 1, int(len(values) * fraction))] if values else None
                assert expected == window[key]
            for role, before in window['before']['processes'].items():
                after = window['after']['processes'][role]
                user = (after['user'] - before['user']) * 1000 / window['hz']
                system = (after['system'] - before['system']) * 1000 / window['hz']
                assert window['cpu'][role] == {'userMs': user, 'systemMs': system, 'totalMs': user + system}
    audit = json.loads((ROOT / 'dispatch-audit.json').read_text())
    counts = audit['counts']
    probes = audit['loadProbeRecords']
    assert audit['originalRunExit'] == 1
    assert [p['invocationId'] for p in probes] == ['node-1.1-load-' + str(i) for i in range(1, 5)]
    assert all(p['ok'] and p['processId'] == 'p0' and p['processGeneration'] == 1 for p in probes)
    assert audit['beforeLoadCheck']['checks'] == 1
    assert audit['afterLoadCheck']['checks'] == len(probes) == 4
    assert counts['ordinary'] == counts['ordinaryRequests'] + len(probes) - 1
    assert counts['durable'] == counts['durableRequests']
    windows = observations['longRun']
    for w in windows.values():
        assert w['newConnections'] == 0
        before = dict(line.split() for line in w['cgroupBefore'].splitlines())
        after = dict(line.split() for line in w['cgroupAfter'].splitlines())
        assert int(after['nr_throttled']) == int(before['nr_throttled'])
        for role, p in w['before']['processes'].items():
            q = w['after']['processes'][role]
            assert (p['pid'], p['start']) == (q['pid'], q['start'])
    expected_ordinary = sum(w['count'] + 200 for w in windows.values() if w['count'])
    expected_durable = sum(w['count'] + 200 for k, w in windows.items() if 'rpc' in k)
    assert expected_ordinary == counts['ordinaryRequests']
    assert expected_durable == counts['durableRequests']
    result = {'originalRunExit': 1, 'postRunProbeReconciliation': True, 'pooledRawCpuMsPerReply': {}, 'profiles': {}}
    for route, keys in [('plain', ['1-plain', '4-plain']), ('rpc', ['2-rpc', '3-rpc'])]:
        result['pooledRawCpuMsPerReply'][route] = {
            role: sum(windows[k]['cpu'][role]['totalMs'] for k in keys) / sum(windows[k]['count'] for k in keys)
            for role in windows[keys[0]]['cpu']
        }
    for mode in ['plain', 'rpc']:
        samples = collections.defaultdict(list)
        with gzip.open(ROOT / (mode + '-stacks.txt.gz'), 'rt') as f:
            for block in f.read().split('\n\n'):
                lines = block.splitlines()
                if not lines:
                    continue
                match = PATTERN.match(lines[0])
                assert match, lines[0]
                frames = lines[1:]
                assert frames
                samples[int(match[2])].append((int(match[3]), int(match[5]), frames))
        profile = {}
        for pid, rows in sorted(samples.items()):
            inclusive = {name: sum(bool(re.search(pattern, '\n'.join(frames))) for _, _, frames in rows)
                         for name, pattern in GROUPS.items()}
            named = lambda line: '[unknown]' not in line
            profile[ROLES.get(pid, 'outside-selected-roles:' + str(pid))] = {
                'pid': pid, 'tids': sorted({r[0] for r in rows}), 'samples': len(rows),
                'samplePeriodMs': sum(r[1] for r in rows) / 1e6,
                'unknownLeafSamples': sum(not named(frames[0]) for _, _, frames in rows),
                'noNamedFrameSamples': sum(not any(map(named, frames)) for _, _, frames in rows),
                'inclusiveSampleCounts': inclusive,
            }
        result['profiles'][mode] = profile
    return result


if __name__ == '__main__':
    print(json.dumps(summarize(), indent=2))
