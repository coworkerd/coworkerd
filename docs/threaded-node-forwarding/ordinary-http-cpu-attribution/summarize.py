#!/usr/bin/env python3
"""Recompute CPU/window/profile summaries from a local normalized capture bundle."""
import argparse
import collections
import gzip
import json
import re
from pathlib import Path

FOCUS = {
    'reportQueue': r'ControlNativeStarts|NativeStartReports|ExecutionProgress<coworkerd::NativeStartReport',
    'budgetReturns': r'ExecutionBudgetReturns|ExecutionCompletions<coworkerd::ExecutionBudgetReturns',
    'allocation': r'operator new|operator delete|malloc|free$|calloc|realloc|allocate_shared|_Sp_counted',
    'mutexOrFutex': r'pthread_mutex|std::mutex|mutex::|futex',
    'ingressControlProtocol': r'IngressExecutionControl|ControlIngressAttemptOpener',
    'acceptingIngress': r'AcceptingIngressAttempt|AcceptingIngressTransport|IngressExecutionHttp',
}


def counters(text):
    return {key: int(value) for key, value in (line.split() for line in text.splitlines())}


def summarize(capture_path):
    windows = []
    rejected = []
    kernel_hashes = set()
    with gzip.open(capture_path, 'rt') as capture:
        identity = None
        for line in capture:
            row = json.loads(line)
            if row['type'] == 'identity':
                identity = row
                assert row['binarySha256'] == row['buildRecord']['binaries']['coworkerd']
                kernel_hashes.add(row['kernelSha256'])
                continue
            if row['type'] == 'contaminated-window':
                rejected.append({'scenario': row['scenario'], 'clients': row['clients'],
                                 'externalActivity': row['externalActivity']})
                continue
            assert row['type'] == 'window' and identity is not None
            count = sum(row['measurement']['completed'])
            assert count == row['n'] and count > 0
            assert row['warmup']['failures'] == row['measurement']['failures'] == 0
            assert row['measurement']['newConnections'] == 0
            hz = row['cpu']['hz']
            node = row['cpu']['processes']['node']
            q0, q1 = counters(row['quotaBefore']), counters(row['quotaAfter'])
            assert q1['nr_throttled'] - q0['nr_throttled'] == 0
            record = {
                'scenario': row['scenario'], 'captureGroup': row['captureGroup'],
                'round': row['round'], 'loops': row['loops'], 'clients': row['clients'],
                'workers': row['workers'], 'source': identity['buildRecord']['sourceCommit'],
                'n': count, 'elapsedMs': row['elapsedMs'], 'rps': row['perSecond'],
                'p50Ms': row['p50Ms'], 'p99Ms': row['p99Ms'],
                'nodeCpuUsPerRequest': node['ticks'] / hz * 1e6 / count,
                'controlCpuUsPerRequest': node['main']['ticks'] / hz * 1e6 / count,
                'workerCpuUsPerRequest': sum(p['ticks'] for name, p in row['cpu']['processes'].items()
                                            if name.startswith('worker')) / hz * 1e6 / count,
                'clientCpuUsPerRequest': row['cpu']['processes']['client']['ticks'] / hz * 1e6 / count,
                'externalActivity': row['externalActivity'],
                'nodeQuotaDelta': {key: q1[key] - q0[key] for key in q0},
                'nodeUnattributedTicks': node['unattributedTicks'],
                'nodeThreads': node['threads'],
            }
            if 'perf' in row:
                profiles = []
                for tid, thread in row['perf']['threads'].items():
                    assert sum(s['periodNs'] for s in thread['stacks'].values()) == thread['periodNs']
                    assert sum(s['samples'] for s in thread['stacks'].values()) == thread['samples']
                    total = thread['periodNs']
                    leaf = collections.Counter()
                    inclusive = collections.Counter()
                    focus = collections.Counter()
                    unknown_leaf = collections.Counter()
                    unknown_any = 0
                    for signature, sample in thread['stacks'].items():
                        frames = json.loads(signature)
                        symbols = [frame['symbol'] for frame in frames]
                        period = sample['periodNs']
                        if not frames:
                            unknown_leaf['empty'] += period
                            continue
                        leaf[symbols[0]] += period
                        for symbol in sorted(set(symbols)):
                            inclusive[symbol] += period
                        if symbols[0] == '[unknown]':
                            unknown_leaf[frames[0]['dso']] += period
                        if '[unknown]' in symbols:
                            unknown_any += period
                        for name, pattern in FOCUS.items():
                            if any(re.search(pattern, symbol) for symbol in symbols):
                                focus[name] += period
                    proc = next(t for t in node['threads'] if str(t['tid']) == tid)
                    profiles.append({
                        'tid': int(tid), 'role': 'CONTROL' if int(tid) == node['pid'] else proc['name'],
                        'samples': thread['samples'], 'periodNs': total,
                        'samplePeriodToProcCpuRatio': total / (proc['ticks'] / hz * 1e9)
                            if proc['ticks'] else None,
                        'unresolvedLeafPct': 100 * sum(unknown_leaf.values()) / total,
                        'unresolvedLeafDsoPct': {dso: 100 * value / total for dso, value in unknown_leaf.items()},
                        'anyUnknownFramePct': 100 * unknown_any / total,
                        'focusInclusivePct': {name: 100 * value / total for name, value in focus.items()},
                        'topLeaf': [{'symbol': name, 'pct': 100 * value / total}
                                    for name, value in leaf.most_common(12)],
                        'namedProductInclusive': [{'symbol': name, 'pct': 100 * value / total}
                            for name, value in inclusive.most_common()
                            if any(term in name for term in ['ControlNativeStarts', 'ExecutionProgress<',
                                'IngressExecutionControl', 'AcceptingIngressAttempt', 'openGranted'])][:20],
                    })
                record['profiles'] = profiles
                record['symbolizerDiagnostics'] = row['perf']['scriptDiagnostics']
            windows.append(record)
    assert len(kernel_hashes) == 1
    return {'method': 'Per-window values; report tables explicitly use means of the two quiet window values. '
                      'Profile focus buckets are overlapping inclusive sample fractions, not additive function time.',
            'kernelSha256': next(iter(kernel_hashes)), 'windows': windows, 'rejected': rejected}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('capture', type=Path, help='local normalized JSONL.gz capture bundle')
    args = parser.parse_args()
    print(json.dumps(summarize(args.capture), indent=2))
