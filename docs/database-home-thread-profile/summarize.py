#!/usr/bin/env python3
"""Recompute #195 CPU per validated reply from the hosted job artifact."""
import argparse
from collections import Counter, defaultdict
import gzip
import json
from pathlib import Path
import re
from statistics import median


# Try named request stages inside out. Generic transport and scheduler frames
# can be callers of several stages, so only use them for unclaimed samples.
STAGES = {
    'Descriptor decoding': r'JsonDoc::|JsonCodec::decode',
    'Home dispatch and admission': (
        r'DurableBootstrap::prepare|ThreadedServer::(?:admitTenant|admitDurableEvent|getWorker|'
        r'getDurableWorker|prepareSlot|pullDescriptor|runDurable|durableRoot|reserve|openDurable)|'
        r'prepareInvocation\(|openDurableRoot\(|DurableAdmission::|DescriptorQueue::|'
        r'SessionPermit::~|TenantPermit::~|DurableIdleLifecycle::|ActorIdFactory::'
    ),
    'SQL request decode': (
        r'Body::(?:json|text|consumeBody)|JsonParser|[Bb]uiltin[s_]*_?JsonParse|'
        r'URL::(?:constructor|getPathname|getSearchParams)|URLSearchParams::|ada::parse'
    ),
    'Isolate entry and JS execution': (
        r'JsgIsolate|IsolateBase::|(?:v8::)?Locker::|v8::Isolate::(?:Enter|Exit)|'
        r'Worker::Lock::|IoContext::(?:run|enter)|(?:v8::internal::)?MicrotaskQueue::|'
        r'Builtins_(?:InterpreterEntryTrampoline|JS(?:Construct|BuiltinsConstruct|RunMicrotasks)|'
        r'RunMicrotasks|JSEntry)|v8::(?:internal::(?:Execution::|Invoke)|Function::Call)'
    ),
    'SQLite engine': (
        r'^sqlite3(?:_|[A-Z])|^(?:wal|vdbe|btree|pager|pcache|unix)[A-Z][A-Za-z0-9_]*\b'
    ),
    'SQL binding, cursor and metadata': r'SqlStorage::|SqliteDatabase::|SqliteResult',
    'Result construction and encoding': (
        r'JsonStringifier|[Bb]uiltin[s_]*_?JsonStringify|'
        r'TextEncoder::|Response::(?:constructor|json|initBody)|Body::extractBody'
    ),
    'Transaction, WAL publication and output gate': (
        r'DurableObjectStorage::(?:sync|transaction|commit)|ActorSqlite::|'
        r'OutputGate::|waitForOutputLocks|waitForOutputGate|DurableWal|ThreadedWalLog|'
        r'WalShipper|SqliteWal|LimitsEnforcedActor'
    ),
    'CPU and memory limits, metering and tracing': (
        r'RequestLimits::(?:Scope|~RequestLimits|publish)|CpuExecution::|writeLimitRow\(|'
        r'AsyncContextFrame::(?:notifyObserver|Scope::)|v8::internal::Isolate::OnPromise(?:Before|After)|'
        r'DurableEventObserver::|BusyIsolateObserver::|(?:Worker::Actor::)?ActorObserver::|'
        r'LimitedResponse::|CpuWatchdog::|TenantTracer::|ProgressObserver::|'
        r'HttpEntryObserver::|trackCpu|clockThread|Limit(?:Scope|Enforcer)|'
        r'LimitObserver::|observeMemory|IsolateMemory::|TenantLog'
    ),
    'Response relay': (
        r'FetchResponse::send|Response::send|ResponseStream|HttpServiceResponse|'
        r'HttpOutputStream|HttpResponseStream|HttpOverCapnp.*Response|ByteStream.*write'
    ),
}
PATTERNS = [(name, re.compile(pattern)) for name, pattern in STAGES.items()]
PROTOCOL = re.compile(r'capnp::.*(?:Rpc|rpc|TwoParty|HttpOverCapnp|HttpService|ByteStream|Message|Segment|Capability|ClientHook)|kj::HttpHeaders::')
ALLOCATION = re.compile(r'^(?:__GI___libc_|__libc_|__GI_)?(?:malloc|calloc|realloc|cfree|free)\b|^operator (?:new|delete)\(|tcmalloc::')
GC = re.compile(r'v8::internal::(?:Heap::Collect|Scavenger|MarkCompact|MinorMarkSweep|Sweeper|IncrementalMarking)')
SAMPLE = re.compile(r'\s(\d+)\s+(\d+)\.(\d{3,9}):\s+(\d+)\s+cpu-clock[\w:-]*:')
FRAME = re.compile(r'^\s*[0-9a-f]+\s+(.+?)(?:\+0x[0-9a-f]+)?\s+\(([^()]*)\)(?:\s+\(inlined\))?\s*$', re.I)


def classify(frames):
    for symbol, _ in frames:
        # Promises enter accounting from V8. Attribute their named observer
        # and CPU-clock calls before their generic isolate callers.
        if GC.search(symbol):
            return 'V8 GC'
        for stage, pattern in PATTERNS:
            if pattern.search(symbol):
                return stage
    for stage, pattern in [('Shared transport', PROTOCOL), ('Allocation without a named stage', ALLOCATION)]:
        if any(pattern.search(symbol) for symbol, _ in frames):
            return stage
    if not frames or frames[0][0] == '[unknown]':
        return 'Unresolved sampled instruction'
    return 'Other resolved CPU'


RESIDUAL = {'Other resolved CPU', 'Unresolved sampled instruction', 'Allocation without a named stage'}
UNWIND = re.compile(r'libunwind::|^_Unwind_')

TRANSPORT_CALLS = {
    'Socket writes and outgoing framing': (
        r'AsyncStreamFd::write|capnp::writeMessages|BufferedMessageStream::writeMessages|'
        r'TwoPartyVatNetwork::OutgoingMessageImpl::send'
    ),
    'Socket reads and incoming framing': (
        r'AsyncStreamFd::tryRead|BufferedMessageStream::tryRead|TwoPartyVatNetwork::receiveIncomingMessage'
    ),
    'HTTP adapter, headers and byte streams': r'HttpOverCapnpFactory::|kj::HttpHeaders::|capnp::.*ByteStream',
    'RPC dispatch and capability lifetime': (
        r'RpcConnectionState::|RpcSystemBase::Impl::acceptLoop|'
        r'(?:LocalClient|LocalRequest|QueuedClient|QueuedPipeline|RpcPipeline|Capability::Client|ClientHook)::'
    ),
    'Message storage and access': (
        r'capnp::(?:_::)?(?:PointerReader|PointerBuilder|MessageReader|MessageBuilder|'
        r'SegmentReader|SegmentBuilder|BuilderArena|ReaderArena|MallocMessageBuilder)::'
    ),
}
OTHER_CALLS = {
    'FD read continuations': r'AsyncStreamFd::tryReadInternal',
    'Event-loop polling and wake-up': r'kj::(?:EventLoop::wait|UnixEventPort::(?:wait|poll))',
}
SESSION = 'ThreadedServer::startDurableSession'
SESSION_FD = re.compile(r'wrapSocketFd|AsyncStreamFd::~AsyncStreamFd')
PROMISE = re.compile(
    r'kj::_::(?:ChainPromiseNode::fire|TransformPromiseNodeBase::get|Event::arm|'
    r'ExclusiveJoinPromiseNode::Branch::fire|EagerPromiseNodeBase::fire|PromiseNode::OnReadyEvent::arm)'
)
DETAIL_PATTERNS = {
    'Shared transport': [(key, re.compile(value)) for key, value in TRANSPORT_CALLS.items()],
    'Other resolved CPU': [(key, re.compile(value)) for key, value in OTHER_CALLS.items()],
}


def detail_site(stage, frames):
    leaf, dso = frames[0]
    if stage == 'Other resolved CPU':
        if UNWIND.search(leaf):
            return 'Stack unwinding', leaf
        if any(SESSION in symbol for symbol, _ in frames):
            fd = next((symbol for symbol, _ in frames if SESSION_FD.search(symbol)), None)
            if fd:
                return 'Home-session socket setup and teardown', fd
    for symbol, _ in frames:
        for name, pattern in DETAIL_PATTERNS[stage]:
            if pattern.search(symbol):
                return name, symbol
    if stage == 'Shared transport':
        return 'Remaining shared transport', leaf
    if PROMISE.search(leaf):
        return 'KJ promise scheduling', leaf
    if dso == '[kernel.kallsyms]':
        return 'Other kernel work', leaf
    return 'Remaining resolved CPU', leaf


def account_sample(frames, samples, assigned, leaves, residual_dso, details, period):
    stage = classify(frames)
    assigned[stage].update(n=1, ns=period)
    leaf = frames[0] if frames else ('[unknown]', '[unknown]')
    leaves[stage][leaf] += period
    samples.update(n=1, ns=period)
    if frames:
        samples['withFrame'] += 1
    if frames and any(dso.endswith('/coworkerd-threaded') and symbol != '[unknown]'
                      for symbol, dso in frames):
        samples['withNamedRuntimeFrame'] += 1
    if stage in RESIDUAL:
        symbol, dso = leaf
        if UNWIND.search(symbol):
            dso = 'Stack unwinding (trigger unknown)'
        residual_dso[dso] += period
    if details is not None and stage in DETAIL_PATTERNS:
        name, site = detail_site(stage, frames)
        counts, sites = details[stage][name]
        counts.update(n=1, ns=period)
        sites[site] += period


def profile(path, interval, host_tid, *, frame_pointer):
    begin, end = map(int, interval)
    assigned = defaultdict(Counter)
    leaves = defaultdict(Counter)
    totals = Counter()
    residual_dso = Counter()
    details = defaultdict(lambda: defaultdict(lambda: (Counter(), Counter()))) if frame_pointer else None
    selected = None
    frames = []
    earliest = latest = None
    with gzip.open(path, 'rt', errors='replace') as stream:
        for line in stream:
            header = SAMPLE.search(line)
            if header:
                if selected is not None:
                    account_sample(frames, totals, assigned, leaves, residual_dso, details, selected)
                tid, seconds, nanos, period = header.groups()
                assert int(tid) == host_tid, (path, tid, host_tid)
                stamp = int(seconds) * 10**9 + int(nanos.ljust(9, '0'))
                period = int(period)
                earliest = stamp if earliest is None else min(earliest, stamp)
                latest = stamp if latest is None else max(latest, stamp)
                selected = period if begin <= stamp < end else None
                frames = []
            elif selected is not None:
                frame = FRAME.match(line)
                if frame:
                    frames.append(frame.groups())
        if selected is not None:
            account_sample(frames, totals, assigned, leaves, residual_dso, details, selected)
    assert totals['n'] > 0, (path, interval, earliest, latest)
    assert totals['ns'] == sum(count['ns'] for count in assigned.values())
    assert sum(residual_dso.values()) == sum(assigned[key]['ns'] for key in RESIDUAL)
    if details is not None:
        for stage, groups in details.items():
            for unit in ('n', 'ns'):
                assert sum(counts[unit] for counts, _ in groups.values()) == assigned[stage][unit]
    return {
        'samples': totals['n'],
        'samplesWithFrame': totals['withFrame'],
        'samplesWithNamedRuntimeFrame': totals['withNamedRuntimeFrame'],
        'residualPeriodByLeafObject': residual_dso,
        'perfNs': totals['ns'],
        'firstSampleNs': earliest,
        'lastSampleNs': latest,
        'periodByStage': assigned,
        **({'stageDetails': {
            stage: {
                name: {**counts, 'leadingSites': dict(sites.most_common(8))}
                for name, (counts, sites) in groups.items()
            }
            for stage, groups in details.items()
        }} if details is not None else {}),
        'leadingLeaves': {
            stage: [{'symbol': symbol, 'dso': dso, 'ns': period}
                    for (symbol, dso), period in entries.most_common(15)]
            for stage, entries in leaves.items()
        },
    }


def window(row, stacks):
    assert row['clients'] == 16 and row['targets'] == ['traffic']
    assert row['warmup']['failures'] == row['measurement']['failures'] == 0
    assert row['n'] == sum(row['measurement']['completed']) > 0
    assert row['clientCpuMax'] == 'max 100000'
    assert row['warmup']['newConnections'] == 16 and row['measurement']['newConnections'] == 0
    elapsed = row['elapsedMs']
    n = row['n']
    home = row['homeCpu']
    ns = home['after']['cpuNs'] - home['before']['cpuNs']
    ticks = home['after']['ticks'] - home['before']['ticks']
    hz = row['cpu']['hz']
    before, after = map(int, home['sampleBoundsNs'])
    begin, end = map(int, row['windowNs'])
    assert before <= begin < end <= after
    if row['operation'] == 'insert':
        confirmations = row['confirm']
        assert confirmations['after']['failures'] == confirmations['after']['unconfirmed'] == 0
        acknowledged = sum(row['warmup']['completed']) + n
        confirmed = confirmations['after']['confirmations'] - confirmations['before']['confirmations']
        assert confirmed == acknowledged
    else:
        acknowledged = confirmed = 0
    result = {
        'operation': row['operation'],
        'mode': row['profileMode'],
        'round': row['round'],
        'replies': n,
        'elapsedMs': elapsed,
        'perSecond': row['perSecond'],
        'p50Ms': row['p50Ms'],
        'p99Ms': row['p99Ms'],
        'homeTid': home['tid'],
        'hostHomeTid': home['hostTid'],
        'cpuNs': ns,
        'homeCore': ns / (elapsed * 10**6),
        'nodeMainCore': row['cpu']['processes']['node']['main']['percentOfCore'] / 100,
        'hostCores': row['cpu']['host']['busyCores'],
        'ticks': ticks,
        'clockHz': hz,
        'tickUsPerReply': ticks * 10**6 / hz / n,
        'cpuUsPerReply': ns / 1000 / n,
        'extraSampleBoundsUs': (after - before - (end - begin)) / 1000,
        'acknowledgedIncludingWarmup': acknowledged,
        'confirmedIncludingWarmup': confirmed,
        'warmupConnections': row['warmup']['newConnections'],
        'timedConnections': row['measurement']['newConnections'],
    }
    if row['profileMode'] == 'profiled':
        perf_data = row['perfCapture']
        assert perf_data['tid'] == home['hostTid']
        result['callGraph'] = perf_data['callGraph']
        result.update(profile(stacks / perf_data['stackFile'], row['windowNs'], home['hostTid'],
                              frame_pointer=perf_data['callGraph'] == 'fp'))
        result['periodUsPerReply'] = result['perfNs'] / 1000 / n
    return result


def pooled(rows):
    replies = sum(row['replies'] for row in rows)
    cpu = sum(row['cpuNs'] for row in rows)
    result = {
        'replies': replies,
        'cpuUsPerReply': cpu / 1000 / replies,
        'ticksUsPerReply': sum(row['tickUsPerReply'] * row['replies'] for row in rows) / replies,
        'cpuUsPerReplyRange': [min(row['cpuUsPerReply'] for row in rows), max(row['cpuUsPerReply'] for row in rows)],
        'medianRepliesPerSecond': median(row['perSecond'] for row in rows),
        'acknowledgedIncludingWarmup': sum(row['acknowledgedIncludingWarmup'] for row in rows),
        'confirmedIncludingWarmup': sum(row['confirmedIncludingWarmup'] for row in rows),
    }
    if rows[0]['mode'] == 'profiled':
        per_stage = defaultdict(float)
        residual = defaultdict(float)
        for row in rows:
            for stage, periods in row['periodByStage'].items():
                per_stage[stage] += periods['ns'] / row['perfNs'] * row['cpuNs']
            for dso, period in row['residualPeriodByLeafObject'].items():
                residual[dso] += period / row['perfNs'] * row['cpuNs']
        assert abs(sum(per_stage.values()) - cpu) < 1, (sum(per_stage.values()), cpu)
        result['stagesUsPerReply'] = {stage: ns / 1000 / replies for stage, ns in per_stage.items()}
        result['residualUsPerReplyByLeafObject'] = {dso: ns / 1000 / replies for dso, ns in residual.items()}
        result['sampleCount'] = sum(row['samples'] for row in rows)
        result['samplesWithFrame'] = sum(row['samplesWithFrame'] for row in rows)
        result['samplesWithNamedRuntimeFrame'] = sum(row['samplesWithNamedRuntimeFrame'] for row in rows)
        result['perfUsPerReply'] = sum(row['perfNs'] for row in rows) / 1000 / replies
        if all('stageDetails' in row for row in rows):
            breakdown = {}
            for stage in DETAIL_PATTERNS:
                names = sorted({name for row in rows for name in row['stageDetails'].get(stage, {})})
                if not names:
                    continue
                estimates = {}
                for name in names:
                    periods = [row['stageDetails'].get(stage, {}).get(name, {}).get('ns', 0) for row in rows]
                    cpu_ns = [period * row['cpuNs'] / row['perfNs'] for period, row in zip(periods, rows)]
                    window_us = [ns / 1000 / row['replies'] for ns, row in zip(cpu_ns, rows)]
                    estimates[name] = {'cpuUsPerReply': sum(cpu_ns) / 1000 / replies,
                                       'roundUsPerReply': dict(zip((row['round'] for row in rows), window_us))}
                assert abs(sum(entry['cpuUsPerReply'] for entry in estimates.values())
                           - result['stagesUsPerReply'][stage]) < 1e-8
                breakdown[stage] = estimates
            result['stageDetails'] = breakdown
    return result


def recording(path, label, expected_operations):
    with (path / (label + '.jsonl')).open() as stream:
        rows = [json.loads(line) for line in stream]
    assert rows[-1]['metric'] == 'complete' and rows[0]['metric'] == 'provenance', label
    provenance = rows[0]
    homes = [row for row in rows if row['metric'] == 'home-thread']
    assert len(homes) == 1
    home = homes[0]['home']
    assert not homes[0]['beforeHomes'] and homes[0]['homes'] == [home]
    assert any(home in row['finalHomes'] for row in rows if row['metric'] == 'home-thread-end')
    isolation = next((row for row in rows if row['metric'] == 'reference-isolation'), None)
    if label == 'fixture':
        assert isolation and isolation['values'] == [1, 73] and home in isolation['afterHomes']
        assert isolation['worker'] == 'traffic' and isolation['objectName'] == 'db'
        assert isolation['operations'] == ['read', 'fixed-read'] and len(set(isolation['tenants'])) == 2
        assert len(isolation['afterHomes']) == 2
        assert len({task['hostTid'] for task in isolation['afterHomes']}) == 2
        assert {task['hostPid'] for task in isolation['afterHomes']} == {home['hostPid']}
    assert any(row.get('nodeCpuMax') == 'max 100000' for row in rows)
    captures = [window(row, path / (label + '-stacks')) for row in rows
                if row['metric'] == 'throughput-window']
    keys = {(row['operation'], row['mode'], row['round']) for row in captures}
    assert keys == {(op, mode, i) for op in expected_operations for mode in ('direct', 'profiled')
                    for i in range(1, 4)}
    assert len(captures) == len(keys)
    for row in captures:
        if row['mode'] == 'profiled':
            assert row['callGraph'] == ('dwarf,8192' if row['round'] == 2 else 'fp')
    assert {row['homeTid'] for row in captures} == {home['tid']}
    assert {row['hostHomeTid'] for row in captures} == {home['hostTid']}
    for row in rows:
        if row['metric'] == 'throughput-confirmation':
            capture = next(item for item in captures if item['operation'] == 'insert'
                           and item['round'] == row['round'] and item['mode'] == row['profileMode'])
            assert capture['acknowledgedIncludingWarmup'] == row['acknowledged']
            assert capture['confirmedIncludingWarmup'] == row['confirmations']
    assert sum(row['metric'] == 'throughput-confirmation' for row in rows) == 6
    summary = {}
    for operation in expected_operations:
        selected = [row for row in captures if row['operation'] == operation]
        summary[operation] = {
            'direct': pooled([row for row in selected if row['mode'] == 'direct']),
            'profiled': pooled([row for row in selected if row['mode'] == 'profiled']),
            'fp': pooled([row for row in selected if row.get('callGraph') == 'fp']),
            'dwarf': pooled([row for row in selected if row.get('callGraph') == 'dwarf,8192']),
        }
    return {'provenance': provenance, 'home': home, 'referenceIsolation': isolation,
            'summary': summary, 'captures': captures}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('artifacts', type=Path, help='directory containing the extracted Actions artifact')
    args = parser.parse_args()
    result = {}
    for name, operations in [('platform', ['read', 'insert']),
                             ('fixture', ['read', 'insert', 'fixed-read', 'constant'])]:
        result[name] = recording(args.artifacts, name, operations)
    for key in ('commit', 'hashes', 'architecture', 'archiveSha256', 'runner', 'settings'):
        assert result['platform']['provenance'][key] == result['fixture']['provenance'][key], key
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
