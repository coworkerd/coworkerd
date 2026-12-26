#!/usr/bin/env python3
"""Count the errors, warnings and signs of trouble in coworkerd logs by kind, and compare them with a list.

A test program checks its results. It does not read the logs of the nodes, so a background task can fail on every
pass while every test passes. This tool reads the logs after a run, reduces each line to a kind (source file and
message without numbers, ids and names), and compares the kinds with known-kinds.json. A kind that is not on the
list is NEW: a person looks at it and writes one sentence about it.

  docker compose logs --no-color --timestamps | python3 -I log-kinds.py
  podman logs --timestamps NAME 2>&1 | python3 -I log-kinds.py node-1=-
  journalctl -u coworkerd -o short-iso-precise > n1.log; python3 -I log-kinds.py n1.log n2.log n3.log
  python3 -I log-kinds.py --window store-stopped=2026-01-01T10:00:00Z..2026-01-01T10:05:00Z run.log

Times without a zone (journalctl without -o short-iso-precise) are read as UTC.

FILE is a path, "-" for standard input, or LABEL=FILE to name the node. The same LABEL twice joins two files. With
several runs in one call write RUN/NODE=FILE; a limit such as "max_total" then holds for each run.

Exit status: 0 every kind is known and within its limits; 1 there is a NEW kind; 2 a file holds no coworkerd line
(nothing was checked) or the call is wrong.

An entry of the list:
  "pattern"        a regular expression that must match the whole kind, or
  "kind"           the kind itself, as --learn prints it
  "what"           one sentence: what it is and why it is acceptable (an entry without it does not count)
  "issue"          the number of the issue, or null
Optional limits. A kind above a limit counts as NEW:
  "max_per_start"  lines per start of the node          "max_per_node"   lines per node
  "max_per_object" lines about one object in a run
  "max_total"      lines in one run                     "max_repeats"    repetitions at a regular interval (default 10)
  "only_during"    name of a --window, or a list of names; lines outside (plus "grace_seconds", default 30) count as NEW
  "overlapping"    with "only_during": only those windows count that overlap a window of this second name
The names of windows in use: store-stopped, node-stopped, disk-stalled, and client-disconnect for a span in which the
test itself cuts client connections.
The window "node-stopped" is partly known from the log: from an announced stop to the next start, and each start. A
node that was killed announces nothing; name that span with --window node-stopped=FROM..TO.
"max_total": 0 describes a kind that must not come back: it stays NEW, with its sentence.
"""
import argparse, calendar, collections, datetime, json, os, re, sys, time

VERSION = 2
CRASH = 'a node started again without an announced stop'
DEFAULT_REPEATS = 10    # A known kind that comes back at a regular interval more often than this counts as NEW.
SHOW_REPEATS = 5        # Shorter regular repetitions are not printed.

# ---- Prefixes -------------------------------------------------------------------------------------------------------
ISO = r'\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(?:[.,]\d+)?(?:Z|[+-]\d\d:?\d\d)?'
ANSI = re.compile(r'\x1b\[[0-9;?]*[A-Za-z]|\x1b\][^\x07]*\x07|[\x00-\x08\x0b-\x1f\x7f]')
HOSTED = re.compile(r'^\ufeff?(?:[^\t]*\t[^\t]*\t)?\ufeff?(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{7}Z) ?')
COMPOSE = re.compile(r'^([A-Za-z0-9][\w.-]*) +\| ?')
# With an ISO time the unit must carry its process id. Otherwise "TIME file.c++:12: warning: ..." and "TIME coworkerd
# failed: ..." of podman logs --timestamps would pass for a host and a unit, and lose exactly what matters.
JOURNAL = re.compile(r'^(?:(' + ISO + r') ([A-Za-z0-9][\w.-]*) (?:([\w@.:\\/-]+?)\[(\d+)\]|(kernel)): ?'
                     r'|([A-Z][a-z]{2} [ \d]\d \d\d:\d\d:\d\d(?:\.\d+)?) ([A-Za-z0-9][\w.-]*) ([\w@.:\\/-]+?)(?:\[(\d+)\])?: ?)')
STAMP = re.compile(r'^(' + ISO + r') (?:(?:stdout|stderr) [FP] )?')
OBSERVED = re.compile(r'"observedAtUnixMs":(\d{12,14})')


def parse_time(text):
    try:
        if text[0].isdigit():
            m = re.match(r'(\d{4})-(\d\d)-(\d\d)[T ](\d\d):(\d\d):(\d\d)(?:[.,](\d+))?(Z|[+-]\d\d:?\d\d)?', text)
            at = calendar.timegm(tuple(int(x) for x in m.groups()[:6]) + (0, 0, 0))
            if m.group(7): at += float('0.' + m.group(7))
            zone = m.group(8)
            if zone and zone != 'Z':
                away = int(zone[1:3]) * 3600 + int(zone[-2:]) * 60
                at -= away if zone[0] == '+' else -away
            return at
        head, _, part = text.partition('.')
        at = time.strptime('%d %s' % (time.gmtime().tm_year, head), '%Y %b %d %H:%M:%S')
        return calendar.timegm(at) + (float('0.' + part) if part else 0)
    except (ValueError, AttributeError, TypeError):
        return None


# ---- Secrets and ids ------------------------------------------------------------------------------------------------
PLAIN_VALUE = r'(?!(?:missing|invalid|absent|expired|unknown|none|null|environment|file|true|false|\*\*\*)\b)'
SECRETS = [
    (re.compile(r'(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]{8,}'), r'\1 ***'),
    (re.compile(r'(?i)(authorization|password|passwd|secret|token|cookie|signature|credential|(?:api|access|private|secret)[-_ ]?key(?:[-_ ]?id)?)'
                r'(\\?["\']?\s*[:=]\s*\\?["\']?)' + PLAIN_VALUE + r'[^\s"\'\\,;}&)]{4,}'), r'\1\2***'),
    (re.compile(r'(?i)(x-amz-[a-z-]+=)[^&\s"]+'), r'\1***'),
    (re.compile(r'\b(?:AKIA|ASIA)[0-9A-Z]{12,}'), '***'),
    (re.compile(r'\beyJ[\w-]{8,}\.[\w-]+(?:\.[\w-]+)?'), '***'),
    (re.compile(r'(?<=://)[^/\s:@"]+:[^/\s@"]+@'), '***@'),
    (re.compile(r'(?<=[?&])([\w-]+)=[^&\s"]+'), r'\1=***'),
]
LONG_ID = re.compile(r'\b(?=\d*[a-f]|0{6})([0-9a-f]{6})[0-9a-f]{6,}\b')
LONG_TOKEN = re.compile(r'(?<![\w/+.-])(?=[\w+=-]*\d)(?=[\w+=-]*[a-z])(?=[\w+=-]*[A-Z])([\w+-]{4})[\w+=-]{24,}')


def hide_secrets(text):
    for pattern, by in SECRETS: text = pattern.sub(by, text)
    return text


def example_of(text):
    text = re.sub(r'\s*stack: .*$', '', text)
    text = LONG_TOKEN.sub('\\1\u2026', LONG_ID.sub('\\1\u2026', text))
    return text if len(text) <= 200 else text[:199] + '\u2026'


# ---- The reduction --------------------------------------------------------------------------------------------------
SOURCE = r'(?:[\w.+-]*/)*([\w+-]+(?:\.[\w-]+)*\.(?:c\+\+|cpp|cc|hpp|h|go|rs|mjs|cjs|js|ts))'
SOURCE_LINE = re.compile(r'(?<![\w.])/?' + SOURCE + r':-?\d+(?::\d+)?')
KJ_LINE = re.compile(r'(?:^|\s)_*(?:[^\s:]*/)?([\w+-]+(?:\.[\w-]+)*\.(?:c\+\+|cpp|cc|hpp|h|go|rs|mjs|cjs|js|ts))' + r':-?\d+: (info|warning|error|fatal|critical|debug): (.*)$')
GLOG_LINE = re.compile(r'^([IWEF])\d{4} \d\d:\d\d:\d\d\.\d+ +(?:\d+ )?([\w./-]+\.go):\d+\]? (.*)$')
TAG_LINE = re.compile(r'^\[([a-z][a-z0-9-]*)\] ?(.*)$')
# Lines of the product itself. A hosted runner writes [command]/usr/bin/git and the like.
PRODUCT_LINE = re.compile(r'^(?:\[[a-z][a-z0-9-]*\] \{"|\[(?:server|membership|control|control-execution|do-format|do-shard|process-pool|'
                          r'deployment|decision-time|tenant)\] |coworkerd(?:-apiserver)? failed: )')
STACK_LINE = re.compile(r'^\s*(?:stack:.*|(?:(?:\S+@)?(?:0x)?[0-9a-f]{5,}\s*)+|.*: returning here\b.*)$')
KEEP = r'HTTP(?:/\d(?:\.\d)?)?[ =:]+\d{3}\b|(?:status|code|errno|signal|answered)[ =:#]+\d+\b|status=\d+/\w+'
PIECES = re.compile(
    '(' + KEEP + ')'
    r'|(?P<url>\b[a-z][a-z0-9+]*://[^\s"\'),;]+)'
    r'|(?P<time>\b' + ISO + ')'
    r'|(?P<worker>\b[\w-]+/[\w-]+@[\w.-]+)'
    r'|(?P<path>(?<![\w<)])/(?:[\w.@+-]+/)*[\w.@+-]+|(?<![\w/])[\w.<>-]+(?:/[\w.@<>-]+){2,})'
    r'|(?P<addr>\b\d+\.\d+\.\d+\.\d+(?::\d+)?\b)'
    r'|(?P<id>\b[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f-]{18,}\b|\b(?=[a-f]*\d)[0-9a-f]{8,}\b|\b(?=[A-Za-z_-]*\d[\w-]*\d[\w-]*\d)(?=[\w-]*[A-Za-z])[\w-]{16,}\b)'
    r'|(?P<node>\bnode-[\w.-]*\d[\w.-]*)'
    r'|(?P<n>(?<![A-Za-z_\d])-?\d+(?:\.\d+)?(?:e[+-]?\d+)?)')
QUOTED = re.compile(r'"(?:[^"\\]|\\.)*"|(?<![\w])\'[^\']*\'(?!\w)|`[^`]*`')
PAIR = re.compile(r'^([^=;]*?[\w)\]]) = (.*)$')
CAUSE_KEY = re.compile(r'(?:^|[.>_ ])(?:e|err|error|exception|reason|cause|message)$|(?i:error\w*\(.*\))$')
CAUSE_VALUE = re.compile(r'^(?:\(\w+\)|_*/?' + SOURCE + r'):-?\d+: ')
PLAIN_PAIR = re.compile(r'\b(node|epoch|address|tenant|worker|target|namespace|object|shard|key|db|database|space|tree|'
                        r'invocation|process|pid|generation|name|id|member|route|class|service|host|path|url|version|parent|entrypoint)'
                        r'=(?!=)(?:"[^"]*"|[^\s,;)]+)')
# Words in names say nothing. Before a text is searched for signs of trouble, everything that names a thing goes.
NAMES = [
    (PLAIN_PAIR, r'\1=*'),
    # One quoted word is a name, unless it is the value of an error or a state. A quoted sentence is no name.
    (re.compile(r'(?i)\b((?:error|reason|status|state|result|outcome|code|cause|detail|event)"?\s*[=:]\s*)["\'](\w[\w -]*)["\']'), r'\1\2'),
    (re.compile(r'"[^"\s]*"|(?<!\w)\'[^\'\s]*\'(?!\w)|`[^`\s]*`'), ' '),
    (re.compile(r'\b[a-z][a-z0-9+]*://\S+|[\w@.+-]*/[^\s,;:)]*'), ' '),          # Addresses, paths, routes, tenant/worker@version.
    (re.compile(r'[\w@.-]+\.(?:service|scope|slice|c\+\+|h)\b|\S+@\S+'), ' '),  # Units, source files, worker@version.
    (re.compile(r'(?i)\b(target|tenant|worker|route|key|namespace|class|database|object|service|binding|entrypoint)s?:? (?=\S*[-_.\d])[\w.-]+'), r'\1'),
]


def without_names(text):
    for pattern, by in NAMES: text = pattern.sub(by, text)
    return text


def reduce_words(text):
    text = SOURCE_LINE.sub(r'\1', text)
    text = re.sub(r'\b[pdq]\d+\b', '<process>', text)     # A process slot.
    text = QUOTED.sub('"*"', text)
    text = PLAIN_PAIR.sub(r'\1=*', text)
    text = PIECES.sub(lambda m: m.group(0) if m.group(1) else '<%s>' % m.lastgroup if m.lastgroup != 'n' else 'N', text)
    # KJ prints the values of a failed comparison after it: expected a == b [1 == 2].
    text = re.sub(r' \[[^\[\]]*(?:==|!=|<=|>=|<|>|&&)[^\[\]]*\](?=;|$)', '', text)
    return re.sub(r'\s+', ' ', text).strip()


def reduce_message(text):
    """A KJ message: words; key = value; error = file:line: type: words; ... Only causes keep their value."""
    text = re.sub(r'\s*\bstack: .*$', '', text)
    kept, names = [], []
    for part in text.split('; '):
        pair = PAIR.match(part)
        if pair and not part.startswith('expected ') and not CAUSE_VALUE.match(part):
            key, value = pair.groups()
            if CAUSE_KEY.search(key) or CAUSE_VALUE.match(value): kept.append('%s = %s' % (key, reduce_words(value)))
            else: names.append(key)
        else:
            kept.append(reduce_words(part))
    result = '; '.join(p for p in kept if p) or 'values of ' + ', '.join(names)
    return result if len(result) <= 400 else result[:400] + '...'


# ---- What a line says -----------------------------------------------------------------------------------------------
WORDS = (r'fail(?:ed|ure|ures|ing|s)?\b|errors?\b|fatal|panic|exception|refus|reject|\blost\b|[-_]lost\b|uncertain|exhaust|conflict|expired|'
         r'obsolete|unprove|missing|cannot|can\'t|could not|invalid|timed[ -]?out|timeout\b|replaced|rotation|paused|abort|abandon|unavailable|'
         r'mismatch|dropped|omitted|skipp|denied|unauthori[sz]ed|corrupt|overload|killed|undetermined|incomplete|interrupted|\blate-|'
         r'-late-|\bstall|unconfirmed|unverified|retry(?:ing)?\b|would-|identity-taken|not handed|\bbroken\b|warning|segfault|sanitizer|terminate called')
TROUBLE = re.compile('(?i)' + WORDS)
# A cheap look before the real one: a line without any of these pieces is not judged.
PIECES_OF_TROUBLE = ('fail', 'error', 'fatal', 'panic', 'exception', 'refus', 'reject', 'lost', 'uncertain', 'exhaust', 'conflict', 'expired', 'obsolete',
                     'unprove', 'missing', 'cannot', "can't", 'could not', 'invalid', 'timed', 'timeout', 'replaced', 'rotation', 'paused', 'abort', 'abandon',
                     'unavailable', 'mismatch', 'dropped', 'omitted', 'skipp', 'denied', 'unauthori', 'corrupt', 'overload', 'killed', 'undetermined',
                     'incomplete', 'interrupted', 'late-', 'stall', 'unconfirmed', 'unverified', 'retry', 'would-', 'identity-taken', 'not handed', 'broken', 'warn',
                     'segfault', 'sanitizer', 'terminate called', 'segmentation', '"status":4', '"status":5', '"code":"', '[websocket]')
ERROR_WORD = re.compile(r'(?i)\bfail(?:ed|ure)?\b|\berror\b|fatal|panic|uncaught|segfault|segmentation|sanitizer|terminate called|assert|RESULT_UNCERTAIN|corrupt')
TROUBLE_KEY = re.compile(r'(?i)(?:fail(?:ed|ures?)|errors?|refused|rejected|lost|uncertain|exhausted|conflicts?|expired|obsolete|unproved|missing|'
                         r'invalid|timedout|aborted|abandoned|dropped|stalled|skipped|mismatch(?:es)?|denied|corrupt(?:ed)?|paused)$')
CAUSE_FIELDS = ('step', 'phase', 'outcome', 'result', 'decision', 'code', 'warning', 'error', 'errnoText', 'reason', 'message', 'cause', 'detail')
# In these lines "reason" is what the tenant's own code said. Only a code of the platform in it belongs to the kind.
TENANT_REASON = {'alarm-failed', 'alarm-extended-retry'}
PLATFORM_CODE = re.compile(r'\b(?:DO_[A-Z_]+|RESULT_UNCERTAIN|LEASE_EXPIRED|[A-Z]+_LIMIT_EXCEEDED|[A-Z]+_(?:UNAVAILABLE|DRAINING))\b')
# Objects whose own keys are names: {"tenants":{"lost-and-found":{...}}}.
NAME_MAP = re.compile(r'(?:^|\.)(?:tenants|workers|routes|targets|namespaces|classes|objects|databases|keys|nodes|members|by[A-Z]\w*)\.$')
SETTINGS = {'configuration', 'limits', 'v8-sandbox', 'log-quota', 'management', 'peer-auth', 'keys', 'started', 'start'}
FIELD = re.compile(r'"(\w+)":(?:"((?:[^"\\]|\\.)*)"?|(true|false|null|-?[\d.]+))')
SUBJECT = re.compile(r'[0-9a-f]{12,}|shard[\w.]*"?(?: = |:|=)"?\d+')
OBJECT = re.compile(r'"(namespaceId|object|objectId|facet)":("[^"]*"|\d+)')
RANK = {'error': 0, 'warning': 1, 'trouble': 2}


def trouble_keys(value, path=''):
    if isinstance(value, dict):
        for key, inner in value.items():
            named = NAME_MAP.search(path) or not re.match(r'\w+$', key)
            name = path + ('*' if named else key)
            if named and not isinstance(inner, dict): continue
            if isinstance(inner, (dict, list)) and (named or not TROUBLE_KEY.search(key)):
                if isinstance(inner, dict) and name.count('.') < 3: yield from trouble_keys(inner, name + '.')
            elif TROUBLE_KEY.search(key) and inner and key not in CAUSE_FIELDS and inner not in ('0', 'false', 'none'): yield name


def judge_close(event, fields):
    """A closed WebSocket. Codes from 3000 and the reason belong to the application; 1000, 1001 and 1005 are ordinary ends."""
    if event != 'close': return None
    code, cause, reason = str(fields.get('code') or ''), str(fields.get('cause') or ''), PLATFORM_CODE.search(str(fields.get('reason') or ''))
    own = code.isdigit() and int(code) >= 3000
    if (own or code in ('', '1000', '1001', '1005')) and not reason and not TROUBLE.search(cause): return None
    parts = ['code: %s' % ('of the application' if own else code or '-')] + (['cause: ' + cause] if cause else []) + (['reason: ' + reason.group(0)] if reason else [])
    return 'trouble', '[websocket] close ' + ' | '.join(parts)


def judge_json(tag, text):
    try:
        fields = json.loads(text)
        if not isinstance(fields, dict): return None
    except ValueError:      # Cut off, or a value that spans two lines.
        fields = {k: (s if s or not o else {'true': True, 'false': False, 'null': None}.get(o, o)) for k, s, o in FIELD.findall(text)}
    event = str(fields.get('event') or fields.get('change') or fields.get('kind') or '')
    if tag == 'websocket': return judge_close(event, fields)
    if tag == 'do-shard' and event.startswith('{'): event = ''
    if event in SETTINGS and not fields.get('warning') and not fields.get('error') and not fields.get('refused'): return None
    parts, words = [], [tag, event]     # [load-failed] and [process-rotation] say it in the tag.
    for name in CAUSE_FIELDS:
        value = fields.get(name)
        if value in (None, '', False) or isinstance(value, (dict, list)): continue
        if name == 'reason' and event in TENANT_REASON:
            value = PLATFORM_CODE.search(str(value))
            if not value: continue
            value = value.group(0)
        words.append(without_names(str(value)))
        parts.append('%s: %s' % (name, reduce_message(str(value))))
    status = fields.get('status')
    bad_status = str(status).isdigit() and int(status) >= 400
    if bad_status: parts.insert(0, 'status %s' % status)
    for name, value in fields.items():      # "failure":{"code":"SERVER_DRAINING","reason":"..."}
        if isinstance(value, dict) and TROUBLE_KEY.search(name) and (value.get('code') or value.get('reason')):
            parts.append('%s: %s' % (name, ' | '.join(reduce_message(str(value[k])) for k in ('code', 'reason') if value.get(k))))
            fields = dict(fields, **{name: None})
            words.append(name)
    keys = sorted(set(trouble_keys(fields)))
    if keys: parts.append('with ' + ', '.join(keys))
    failed = re.search(r'fail', tag + ' ' + event) or fields.get('error') or str(fields.get('level', '')).lower() in ('error', 'fatal')
    if failed: level = 'error'
    elif fields.get('warning') or event == 'warning' or str(fields.get('level', '')).lower() == 'warning': level = 'warning'
    elif bad_status or keys or fields.get('code') or any(TROUBLE.search(w) for w in words): level = 'trouble'
    else: return None
    return level, ' '.join(x for x in ['[%s]' % tag, event] + ([' | '.join(parts)] if parts else []) if x)


def judge(body):
    """Returns (level, kind), or None for a line without a sign of trouble."""
    found = KJ_LINE.search(body)
    tag = TAG_LINE.match(body)
    if found and not tag:
        source, level, message = found.groups()
        if level in ('info', 'debug'):
            if not TROUBLE.search(without_names(reduce_message(message))): return None
            shown = 'trouble'
        else: shown = 'warning' if level == 'warning' else 'error'
        return shown, '%s %s: %s' % (source, level, reduce_message(message))
    if tag:
        name, text = tag.groups()
        if text.startswith('{'): return judge_json(name, text)
        said = without_names(text)
        if not TROUBLE.search(said): return None
        return ('error' if ERROR_WORD.search(said) else 'trouble'), '[%s] %s' % (name, reduce_message(text))
    glog = GLOG_LINE.match(body)
    if glog:
        letter, source, message = glog.groups()
        if letter == 'I': return None
        return ('warning' if letter == 'W' else 'error'), 'other: %s %s: %s' % (source.split('/')[-1], letter, reduce_words(message))
    said = without_names(body)
    if STACK_LINE.match(body) or not TROUBLE.search(said): return None
    return ('error' if ERROR_WORD.search(said) else 'trouble'), 'text: ' + reduce_message(body)


# ---- Reading --------------------------------------------------------------------------------------------------------
class Stream:
    def __init__(self, label):
        self.label, self.named = label, collections.Counter()
        self.run = label.split('/')[0] if '/' in label else ''
        self.lines = self.product = self.tenant = self.starts = 0
        self.clock = None
        self.last = self.began = self.stopping = None      # Times: any line, a process start, an announced stop.
        self.announced = self.crashed = False


class Seen:
    def __init__(self, level):
        self.level, self.count, self.example = level, collections.Counter(), None
        self.times = collections.defaultdict(lambda: collections.defaultdict(list))
        self.guessed = False
        self.repeat = None
        self.objects = collections.Counter()    # (run, object) -> lines


class Reader:
    def __init__(self):
        self.streams, self.kinds, self.others = {}, {}, collections.Counter()
        self.runner_lines = 0
        self.blind = []
        self.stops = []         # Spans in which a node was started, or stopped after it had announced that.

    def stream(self, key, label):
        found = self.streams.get(key)
        if not found: found = self.streams[key] = Stream(label)
        return found

    def read(self, lines, name, label=None):
        product = 0
        base = label or (os.path.splitext(os.path.basename(name))[0] if name != '-' else 'stdin')
        for raw in lines:
            raw = ANSI.sub('', raw.rstrip('\r\n'))
            if not raw: continue
            at = service = unit = None
            hosted = HOSTED.match(raw)
            if hosted: raw = raw[hosted.end():]     # The time of the hosted runner is the time of printing.
            compose = COMPOSE.match(raw)
            if compose: service, raw = compose.group(1), raw[compose.end():]
            journal = None if compose else JOURNAL.match(raw)
            if journal:
                iso, host, unit, _, kernel, plain, plain_host, plain_unit, _ = journal.groups()
                at, service, unit = parse_time(iso or plain), host or plain_host, unit or kernel or plain_unit
                raw = raw[journal.end():]
            else:
                stamp = STAMP.match(raw)
                if stamp: at, raw = parse_time(stamp.group(1)), raw[stamp.end():]
            tagged = raw.startswith('[') and TAG_LINE.match(raw)
            ours = PRODUCT_LINE.match(raw)
            if hosted and not compose and not ours and not KJ_LINE.search(raw):
                self.runner_lines += 1
                continue
            key = (label, '') if label else (name, service or '')
            stream = self.streams.get(key) or self.stream(key, label or service or base)
            stream.lines += 1
            if ours:
                product += 1
                stream.product += 1
                if raw.startswith(('[do-log]', '[membership]', '[process-pool]', '[do-shard]')):
                    own = re.search(r'"nodeId":"([^"]+)"', raw)
                    if own: stream.named[own.group(1)] += 1
            guessed = at is None
            if guessed:
                seen = OBSERVED.search(raw)
                if seen: stream.clock = int(seen.group(1)) / 1000.0
                at = stream.clock
            if ours and raw.startswith(('[server]', '[server-drain]')): self.life(stream, key, raw, at)
            if ours and at is not None: stream.last = at
            if raw.startswith('[tenant-log]'):
                stream.tenant += 1
                continue
            low = raw.lower()
            if not any(piece in low for piece in PIECES_OF_TROUBLE):
                if ours and tagged: self.other(tagged, raw)
                continue
            clean = hide_secrets(raw)
            verdict = judge(clean)
            if unit and unit.startswith('systemd') and verdict: verdict = verdict[0], verdict[1].replace('text: ', 'systemd: ', 1)
            if not verdict:
                if ours and tagged: self.other(tagged, raw)
                continue
            level, kind = verdict
            if unit and unit.startswith('systemd'): kind = re.sub(r'[\w@-]+\.service', '<unit>', kind)
            self.add(level, kind, key, clean, at, guessed)
        if not product: self.blind.append(name)

    def life(self, stream, key, raw, at):
        """Starts and stops. A start after no announced stop is a kind of its own: a crash, or a kill by the test."""
        if raw.startswith('[server] {"event":"configuration"'):
            stream.crashed = stream.product > 3 and not stream.announced    # A few lines may come before the first start.
            if stream.crashed:
                self.add('trouble', CRASH, key, raw, at)
            stream.began = stream.stopping if stream.stopping is not None else at
            stream.stopping, stream.announced = None, False
        elif raw.startswith('[server] ready http'):
            stream.starts += 1
            # A start that nobody announced must not excuse itself or what follows from it.
            if at is not None and not stream.crashed: self.stops.append((at if stream.began is None else stream.began, at))
            stream.began = None
        elif '"event":"announce"' in raw: stream.stopping, stream.announced = at, True

    def add(self, level, kind, key, text, at, guessed=False):
        seen = self.kinds.get(kind)
        if not seen: seen = self.kinds[kind] = Seen(level)
        seen.count[key] += 1
        if seen.example is None: seen.example = example_of(text)
        seen.objects[self.streams[key].run, ' '.join(v for _, v in OBJECT.findall(text))] += 1
        if at is not None:
            seen.times[key][hash(tuple(SUBJECT.findall(text)[:4]))].append(at)
            seen.guessed |= guessed

    def other(self, tagged, raw):
        event = re.search(r'"event":"([\w-]+)"', raw)
        self.others['[%s]%s' % (tagged.group(1), ' ' + event.group(1) if event else '')] += 1

    def finish(self):
        """Name the streams: one that is no name of its own takes the nodeId that its lines carry."""
        for stream in self.streams.values():
            if stream.stopping is not None: self.stops.append((stream.stopping, stream.last))
        used = collections.Counter()
        for (label, _), stream in self.streams.items():
            if stream.named and not label_given(label, stream): stream.label = stream.named.most_common(1)[0][0]
        for stream in self.streams.values():
            used[stream.label] += 1
            if used[stream.label] > 1: stream.label += '#%d' % used[stream.label]
        for seen in self.kinds.values():
            for key, subjects in seen.times.items():
                together = sorted(t for times in subjects.values() for t in times)
                candidates = [together] + ([sorted(t) for t in subjects.values() if len(t) >= SHOW_REPEATS] if len(subjects) > 1 else [])
                for times in candidates:
                    best = regular(times)
                    if best and (not seen.repeat or best[0] > seen.repeat[0]): seen.repeat = best + (key,)


def label_given(label, stream):
    return stream.label == label


def regular(times):
    """The longest run at a regular interval: (repetitions, seconds, first, last). One pass may write several lines."""
    best = None
    for window in (0.3, 2.0, 8.0):
        beats = []
        last = None
        for t in times:
            if last is None or t - last > window: beats.append(t)
            last = t
        gaps = [b - a for a, b in zip(beats, beats[1:])]
        i = 0
        while i < len(gaps):
            mean, total, n, missed, j = gaps[i], gaps[i], 1, 0, i + 1
            if mean < max(0.8, 2 * window): i += 1; continue
            while j < len(gaps):
                slack = max(0.15 * mean, 0.4)
                if abs(gaps[j] - mean) <= slack: total += gaps[j]; n += 1; mean = total / n
                elif abs(gaps[j] - 2 * mean) <= slack and missed * 5 < n: missed += 1
                else: break
                j += 1
            if n + 1 >= SHOW_REPEATS and (not best or n + 1 > best[0]): best = (n + 1, mean, beats[i], beats[j])
            i = max(j, i + 1)
    return best


# ---- The list -------------------------------------------------------------------------------------------------------
LIMITS = {'pattern', 'kind', 'what', 'issue', 'max_per_start', 'max_per_node', 'max_per_object', 'max_total', 'max_repeats', 'only_during', 'overlapping', 'grace_seconds'}


def load_list(path):
    with open(path, encoding='utf-8') as f: entries = json.load(f)
    if isinstance(entries, dict): entries = entries['kinds']
    for number, entry in enumerate(entries, 1):
        extra = set(entry) - LIMITS
        if extra: raise ValueError('entry %d: unknown field %s' % (number, ', '.join(sorted(extra))))
        if ('pattern' in entry) == ('kind' in entry): raise ValueError('entry %d: give either "pattern" or "kind"' % number)
        if 'overlapping' in entry and 'only_during' not in entry: raise ValueError('entry %d: "overlapping" needs "only_during"' % number)
        entry['match'] = re.compile(entry['pattern'] if 'pattern' in entry else re.escape(entry['kind']))
        entry['used'] = 0
    return entries


def compare(reader, entries, windows):
    rows = []
    given, windows = windows, dict(windows)
    windows['node-stopped'] = list(given.get('node-stopped', [])) + reader.stops
    for kind, seen in reader.kinds.items():
        # The first fitting entry in the file counts.
        entry = next((e for e in entries if e['match'].fullmatch(kind)), None)
        why = []
        if not entry: why.append('not on the list')
        else:
            entry['used'] += 1
            if not str(entry.get('what') or '').strip(): why.append('its entry has no sentence')
            total = sum(seen.count.values())
            runs = collections.Counter()
            for key, count in seen.count.items(): runs[reader.streams[key].run] += count
            for run, count in runs.items():
                if 'max_total' in entry and count > entry['max_total']:
                    why.append('%s%d lines, the limit is %d' % (run and run + ': ', count, entry['max_total']))
            most = max(seen.objects.values())
            if 'max_per_object' in entry and most > entry['max_per_object']:
                why.append('%d lines about one object, the limit is %d' % (most, entry['max_per_object']))
            for key, count in seen.count.items():
                stream = reader.streams[key]
                if 'max_per_node' in entry and count > entry['max_per_node']:
                    why.append('%s: %d lines, the limit is %d' % (stream.label, count, entry['max_per_node']))
                if 'max_per_start' in entry and count > entry['max_per_start'] * max(1, stream.starts):
                    why.append('%s: %d lines in %d starts, the limit is %d for each' % (stream.label, count, stream.starts, entry['max_per_start']))
            repeats = entry.get('max_repeats', DEFAULT_REPEATS)
            if repeats is not None and seen.repeat and seen.repeat[0] > repeats:
                why.append('%d repetitions every %.1f s, the limit is %d' % (seen.repeat[0], seen.repeat[1], repeats))
            if 'only_during' in entry:
                names, grace = entry['only_during'], entry.get('grace_seconds', 30)
                if isinstance(names, str): names = [names]
                known = given if kind == CRASH else windows
                name, spans = ' or '.join(names), [w for n in names for w in known.get(n, [])]
                if 'overlapping' in entry:
                    name += '" that overlaps "' + entry['overlapping']
                    spans = [(a, b) for a, b in spans if any(a <= d and c <= b for c, d in known.get(entry['overlapping'], []))]
                times = [t for subjects in seen.times.values() for ts in subjects.values() for t in ts]
                outside = total - len(times) + sum(1 for t in times if not any(a <= t <= b + grace for a, b in spans))
                if outside: why.append('%d of %d lines outside "%s"%s' % (outside, total, name, '' if any(n in given for n in names) else ' (no --window was given)'))
        rows.append((kind, seen, entry, why))
    rows.sort(key=lambda r: (not r[3], RANK[r[1].level], -sum(r[1].count.values()), r[0]))
    return rows


def parse_windows(texts):
    windows = collections.defaultdict(list)
    for text in texts:
        name, eq, span = text.partition('=')
        a, dots, b = span.partition('..')
        begin, end = (parse_time(a) if a else None), (parse_time(b) if b else None)
        if not eq or not dots or begin is None or end is None: raise ValueError('--window wants NAME=TIME..TIME with ISO times, got ' + text)
        windows[name].append((begin, end))
    return windows


# ---- Output ---------------------------------------------------------------------------------------------------------
def clock(t):
    return datetime.datetime.fromtimestamp(t, datetime.timezone.utc).strftime('%m-%d %H:%M:%S')


def span(seen):
    times = [t for subjects in seen.times.values() for ts in subjects.values() for t in ts]
    return (min(times), max(times)) if times else (None, None)


def as_json(reader, rows, entries):
    def row(kind, seen, entry, why):
        first, last = span(seen)
        return {'kind': kind, 'level': seen.level, 'new': bool(why), 'why': why, 'what': entry.get('what') if entry else None,
                'issue': entry.get('issue') if entry else None, 'total': sum(seen.count.values()),
                'nodes': {reader.streams[k].label: n for k, n in seen.count.items()}, 'firstUnixMs': first and round(first * 1000),
                'lastUnixMs': last and round(last * 1000), 'timesFromNeighbours': seen.guessed,
                'repeat': seen.repeat and {'times': seen.repeat[0], 'everySeconds': round(seen.repeat[1], 2), 'firstUnixMs': round(seen.repeat[2] * 1000),
                                           'lastUnixMs': round(seen.repeat[3] * 1000), 'node': reader.streams[seen.repeat[4]].label},
                'example': seen.example}
    return {'nodes': {s.label: {'lines': s.lines, 'coworkerdLines': s.product, 'tenantLines': s.tenant, 'starts': s.starts}
                      for s in reader.streams.values()},
            'filesWithoutCoworkerdLines': reader.blind, 'kinds': [row(*r) for r in rows],
            'summary': summary(reader, rows),
            'unusedEntries': [e.get('pattern') or e.get('kind') for e in entries if not e['used']]}


def summary(reader, rows):
    """One line to paste. It names no node, tenant or path."""
    streams = [s for s in reader.streams.values() if s.product]
    many = lambda n, word: '%d %s%s' % (n, word, '' if n == 1 else 's')
    repeats = sorted((r for r in rows if r[1].repeat), key=lambda r: -r[1].repeat[0])
    text = 'log-kinds v%d: %s, %s, %s; %d lines, %d of coworkerd; %s, %d NEW; regular repeats: ' % (
        VERSION, many(len({s.run for s in streams}) or 1, 'run'), many(len(streams), 'log'), many(sum(s.starts for s in streams), 'start'),
        sum(s.lines for s in reader.streams.values()), sum(s.product for s in streams), many(len(rows), 'kind'), sum(1 for r in rows if r[3]))
    if repeats: text += '%s, longest %d x every %.1f s: %s' % ((many(len(repeats), 'kind'),) + repeats[0][1].repeat[:2] + (repeats[0][0][:120],))
    else: text += 'none'
    return text + ('; NOTHING CHECKED in %s' % many(len(reader.blind), 'file') if reader.blind else '')


def print_table(reader, rows, entries, out, others):
    streams = [(k, s) for k, s in reader.streams.items() if s.product or any(k in seen.count for seen in reader.kinds.values())]
    streams.sort(key=lambda p: p[1].label)
    for _, s in streams:
        out('%-20s %8d lines, %d of coworkerd, %d starts%s' % (s.label, s.lines, s.product, s.starts, ', %d tenant lines not read' % s.tenant if s.tenant else ''))
    if reader.runner_lines: out('%d lines of the hosted runner itself were not read' % reader.runner_lines)
    width = [max(6, len(s.label)) for _, s in streams]
    out('')
    out(' '.join(['state', 'level  '] + ['%*s' % (w, s.label) for w, (_, s) in zip(width, streams)] +
                 ['first (UTC)    ', 'last           ', 'longest regular run ', 'kind']))
    for kind, seen, entry, why in rows:
        first, last = span(seen)
        mark = '~' if seen.guessed else ' '
        run = '%d x every %.1f s' % seen.repeat[:2] if seen.repeat else '-'
        out(' '.join(['NEW  ' if why else 'known', '%-7s' % seen.level] +
                     ['%*s' % (w, seen.count.get(k) or '.') for w, (k, _) in zip(width, streams)] +
                     [clock(first) + mark if first else '-              ', clock(last) + mark if last else '-              ', '%-20s' % run, kind]))
        if entry and entry.get('what'): out('        = %s%s' % (entry['what'], ' (#%s)' % entry['issue'] if entry.get('issue') else ''))
        if why:
            out('        ! ' + '; '.join(why[:4]) + (' ...' if len(why) > 4 else ''))
            out('        > ' + seen.example)
    if any(seen.guessed for _, seen, _, _ in rows): out('\n~ the line has no time of its own; the time is that of an earlier line')
    if others:
        out('\nOther coworkerd lines (not judged):')
        for name, count in reader.others.most_common(others): out('%8d  %s' % (count, name))
    new = sum(1 for r in rows if r[3])
    out('\n%d kinds, %d NEW, %d known; %d entries of the list matched nothing' %
        (len(rows), new, len(rows) - new, sum(1 for e in entries if not e['used'])))
    for name in reader.blind: out('NOTHING WAS CHECKED in %s: it holds no coworkerd line' % name)


# ---- Self-test ------------------------------------------------------------------------------------------------------
NS, OBJ = '81d369fca3855415de089e2b5ca9f967b63a72081f3240a9555b5b5272666b9e', '95a75ee1bc0d431d85feac7d43bd615fefc57c0555e1edcebb7c990792858f34'
INSTALL = ('/repo/node/data/node-opening.c++:%d: error: database installation failed; held->winner.shard.number = %d; term = %d; '
           'db.object.objectId.c_str() = %s; error = /repo/node/data/%s stack: /opt/coworkerd/bin/coworkerd@d921fa /opt/coworkerd/bin/coworkerd@e0d09c')
MISSING = 'node-opening.c++:1234: failed: expected !needsLocalSize(db); missing local recovery size'
DELIVERY = '[do-log] {"event":"delivery-failed","nodeId":"node-%d","reason":"%s"}'


def self_test():
    failures = []

    def check(name, good, detail=''):
        print(('ok    ' if good else 'FAIL  ') + name + ('' if good else ': %s' % (detail,)))
        if not good: failures.append(name)

    def scan(lines, label=None):
        reader = Reader()
        reader.read(lines, 'test.log', label)
        reader.finish()
        return reader

    def kinds(*lines): return list(scan(lines).kinds)

    same = kinds(INSTALL % (668, 797, 17, OBJ, MISSING), INSTALL % (621, 3, 1, '1c41ac888043033f493131d66eea687863f727c953d9a3b58db1bd4b183e472b', MISSING))
    check('the same cause with other numbers, ids and lines is one kind', same == [
        'node-opening.c++ error: database installation failed; error = node-opening.c++: failed: expected !needsLocalSize(db); missing local recovery size'], same)
    two = kinds(INSTALL % (668, 797, 17, OBJ, MISSING), INSTALL % (668, 797, 17, OBJ, 'bucket-open.h:88: failed: expected tail == end [4 == 5]; the bucket holds a gap'))
    check('another cause behind the same message is another kind', len(two) == 2 and '[' not in two[1], two)
    codes = kinds('[do-shard] background write failed node=node-2 error=cannot verify listed member (heartbeat HTTP 404)',
                  '[do-shard] background write failed node=node-3 error=cannot verify listed member (heartbeat HTTP 404)',
                  '[do-shard] background write failed node=node-3 error=cannot verify listed member (heartbeat HTTP 503)')
    check('node names go, HTTP status codes stay', len(codes) == 2, codes)
    fenced = '[do-log] {"event":"owner-fenced","nodeId":"node-1","nodeEpoch":"%d","namespaceId":"%s","shard":%d,"throughShardEpoch":"1","reason":"%s"}'
    reasons = kinds(fenced % (1, NS, 139, 'membership-expired'), fenced % (6, OBJ, 156, 'membership-expired'), fenced % (6, NS, 156, 'maintenance'))
    check('the reason of an event is part of the kind', reasons == ['[do-log] owner-fenced reason: membership-expired', '[do-log] owner-fenced reason: maintenance'] or
          reasons == ['[do-log] owner-fenced reason: membership-expired'], reasons)
    quiet = kinds('[membership] {"event":"conditional-put","nodeId":"node-1","measurement":{"writers":4,"errors":[],"failed":0}}',
                  '[do-shard] {"nodeId":"node-2","event":"alarm-discovery","namespaceId":"","shard":0,"locators":0,"observedAtUnixMs":1797965673118}')
    check('counters at zero and ordinary events are no trouble', quiet == [], quiet)

    line = DELIVERY % (2, 'unverified namespace')
    forms = {'compose': 'node-2-1     | ' + line, 'compose with times': 'node-2-1  | 2026-12-22T18:42:51.159000000Z ' + line,
             'journalctl, ISO times': '2026-12-22T18:42:51.159000+00:00 host1 coworkerd[1281313]: ' + line,
             'journalctl, default': 'Dec 22 18:42:51 host1 coworkerd[1281313]: ' + line, 'podman with times': '2026-12-22T18:42:51.159000000+00:00 ' + line,
             'hosted run': '2026-12-22T18:42:59.3899789Z node-2-1     | ' + line, 'gh run view': 'Cluster tests (1)\tRun tests\t2026-12-22T18:42:59.3899789Z node-2-1  | ' + line}
    for name, text in forms.items():
        reader = scan([text])
        check('prefix removed: ' + name, list(reader.kinds) == ['[do-log] delivery-failed reason: unverified namespace'] and
              [s.label for s in reader.streams.values()] == ['node-2'], (list(reader.kinds), [s.label for s in reader.streams.values()]))
    timed = scan([forms['journalctl, ISO times']])
    check('the time of the journal is read', span(next(iter(timed.kinds.values())))[0] == 1797964971.159)

    task = ('2026-12-22T%02d:%02d:%02d.%d00000+00:00 host1 coworkerd[7]: [do-log] {"event":"task-failed","nodeId":"node-1","nodeEpoch":"%d","error":'
            '"expected position && position == through && prefixInBucket(scope, term, position); missing verified publication boundary"}')
    at = lambda s: (10 + s // 3600, s // 60 % 60, s % 60, s % 7, 1)
    passes = [task % at(30 * n + d) for n in range(114) for d in (0, 1)]
    run = scan(passes)
    repeat = next(iter(run.kinds.values())).repeat
    check('a failure on every pass is found with its interval', repeat and repeat[0] >= 110 and abs(repeat[1] - 30) < 1, repeat)
    chance = scan([task % at(s) for s in (0, 7, 100, 130, 600, 1900, 1904, 3500)])
    check('lines at random times are no regular run', next(iter(chance.kinds.values())).repeat is None, next(iter(chance.kinds.values())).repeat)

    def state(reader, *entries, **windows):
        for e in entries: e.update(match=re.compile(e['pattern']), used=0)
        return [bool(why) for _, _, _, why in compare(reader, entries, windows)]
    known = {'pattern': r'\[do-log\] task-failed error: .*missing verified publication boundary', 'what': 'A sentence.'}
    check('an unknown error is NEW', state(scan([INSTALL % (668, 1, 1, OBJ, MISSING)]), known) == [True])
    check('a known kind is known', state(scan(passes[:2]), known) == [False])
    check('a known kind that fails on every pass is NEW', state(run, known) == [True])
    check('an entry without a sentence does not count', state(scan(passes[:2]), dict(known, what='')) == [True])
    check('a limit for each start holds', state(scan(passes[:4]), dict(known, max_per_start=3)) == [True] and state(scan(passes[:4]), dict(known, max_per_start=4)) == [False])
    begin = parse_time('2026-12-22T10:00:00Z')
    check('a window holds', state(scan(passes[:4]), dict(known, only_during='stop'), stop=[(begin, begin + 60)]) == [False] and
          state(scan(passes[:4]), dict(known, only_during='stop')) == [True])

    life = ['[server] {"event":"configuration","version":"0.7.2"}', '[server] ready http=0.0.0.0:8080', DELIVERY % (1, 'x failed'),
            '[server-drain] {"nodeId":"node-1","event":"announce","phase":"draining","atUnixMs":1797944258410}', '[server-drain] {"nodeId":"node-1","event":"exit"}']
    calm, killed = scan(life + life), scan(life[:3] * 2 + life)
    check('a start without an announced stop is a kind', not any('announced' in k for k in calm.kinds) and
          any('announced' in k for k in killed.kinds) and next(iter(calm.streams.values())).starts == 2, (list(calm.kinds), list(killed.kinds)))
    crash = ['2026-12-22T10:00:%02dZ %s' % (n, x) for n, x in enumerate(life[:3] * 2)]
    during = {'pattern': '.*', 'what': 'A sentence.', 'only_during': 'node-stopped'}
    found = {kind: bool(why) for kind, _, _, why in compare(scan(crash), [dict(during, match=re.compile('.*'), used=0)], {})}
    check('a start without an announced stop does not excuse itself', found.get(CRASH) is True, found)
    begin = parse_time('2026-12-22T10:00:00Z')
    check('a --window for the kill does', not any(state(scan(crash), during, **{'node-stopped': [(begin, begin + 60)]})))
    stop = ['2026-12-22T10:%02d:00Z %s' % (m, x) for m, x in enumerate(life[3:4] + [DELIVERY % (1, 'x failed')] + life[:2], 1)]
    check('an announced stop opens the window', state(scan(stop), {'pattern': '.*', 'what': 'A sentence.', 'only_during': 'node-stopped'}) == [False])

    # Version 2.
    bodies = {'/src/node/main.c++:15984: warning: upload scratch is small; budget / 2 = 11295918592': 'main.c++ warning: upload scratch is small',
              '[server] RESULT_UNCERTAIN: peer request result uncertain node=node-3 detail=Peer disconnected.': '[server] RESULT_UNCERTAIN: peer request result uncertain node=* detail=Peer disconnected.',
              'coworkerd failed: node/config.c++:12: failed: expected port > 0; the port is not valid': 'text: coworkerd failed: config.c++: failed: expected port > N; the port is not valid'}
    for form, before in {'podman logs --timestamps': '2026-12-23T04:50:00.200000000Z ', 'podman with a zone': '2026-12-23T04:50:00.200000000+08:00 ', 'no time': '',
                         'compose with times': 'node-1-1  | 2026-12-23T04:50:00.200000000Z ', 'journalctl -o short-iso': '2026-12-23T04:50:00+0000 host1 coworkerd[12]: ',
                         'journalctl': 'Dec 23 04:50:00 host1 coworkerd[12]: '}.items():
        reader = scan([before + b for b in bodies])
        check('source file, severity and first word survive: ' + form, sorted(reader.kinds) == sorted(bodies.values()) and len(reader.streams) == 1, (list(reader.kinds), len(reader.streams)))
    execute = '[server] execute target=acme/%s@v1 kind=%s tree=node-1.2-tree-39 invocation=node-1.2-invocation-160'
    named = kinds(*[execute % (n, k) for n in ('alarm-retry', 'lost-and-found', 'failed') for k in ('durable', 'ingress')],
                  '[server] loading tenant retry-shop from the route "refused"', '[server] ready for worker lost-orders at https://conflict.example/expired/x',
                  '[deployment] file target=shop/timeout-check@v2 tenant=error key=missing-key route=*/failed/*',
                  '[tenant] {"event":"loaded","tenant":"refused","worker":"acme/error","tenants":{"lost":3,"failed":{"requests":3}}}')
    check('a word in the name of a target, tenant, Worker, route or key is no sign of trouble', named == [], named)
    still = kinds((execute % ('alarm-retry', 'durable')) + ' failed: timed out', '[server] peer request failed: tenant=retry-shop error="refused"')
    check('trouble beside such a name is still found', still == ['[server] execute target=* kind=durable tree=* invocation=* failed: timed out',
          '[server] peer request failed: tenant=* error="*"'], still)
    where = kinds('/build/x@y=1/node/durable-shards.c++:325: warning: registered shard departure incomplete; e = common/object-store.c++:683: failed: object store request failed')
    check('any path before a source file is removed', where == ['durable-shards.c++ warning: registered shard departure incomplete; e = object-store.c++: failed: object store request failed'], where)

    close = '[websocket] {"event":"close","nodeId":"node-1","role":"execution","direction":"client","code":%d,"reason":"%s","cause":"%s","messages":{"toWorker":1,"toClient":1}}'
    closed = kinds(close % (1000, 'please retry later', ''), close % (1001, '', ''), close % (4001, 'login failed', ''), close % (1006, 'x', 'client-lost'),
                   close % (1006, '', ''), close % (1011, 'RESULT_UNCERTAIN', 'worker-lost'))
    check('ordinary ends of a WebSocket are none, others keep code and cause', closed == ['[websocket] close code: 1006 | cause: client-lost', '[websocket] close code: 1006',
          '[websocket] close code: 1011 | cause: worker-lost | reason: RESULT_UNCERTAIN'], closed)
    alarm = '[do-log] {"event":"alarm-failed","nodeId":"node-1","nodeEpoch":"1","namespaceId":"%s","objectId":"%s","facet":0,"atUnixMs":1797982213506,"retries":1,"afterMs":2000,"reason":"%s"}'
    words = kinds(alarm % (NS, '95a75ee1bc0d', 'my shop is closed'), alarm % (NS, '95a75ee1bc0d', 'token 17 lost'), alarm % (NS, '95a75ee1bc0d', 'STORAGE_UNAVAILABLE'))
    check('the words of a tenant are no part of the kind, a code of the platform is', words == ['[do-log] alarm-failed', '[do-log] alarm-failed reason: STORAGE_UNAVAILABLE'], words)
    launcher = '[coworkerd-launcher] {"event":"failed","protocol":2,"version":"0.7.2","pid":%d,"step":"hostname","error":"sethostname workerd","errno":%d,"errnoText":"%s"}'
    step = kinds(launcher % (12, 1, 'Operation not permitted'), launcher % (13, 1, 'Operation not permitted'), launcher % (14, 22, 'Invalid argument'))
    check('the error of the system is part of the kind', step == ['[coworkerd-launcher] failed step: hostname | error: sethostname workerd | errnoText: ' + t
          for t in ('Operation not permitted', 'Invalid argument')], step)

    each = [alarm % (NS, o, 'x') for o in ('95a75ee1bc0d', '08d3ee44dc54') for _ in range(3)]
    check('a limit for each object holds', state(scan(each), {'pattern': '.*', 'what': 'A sentence.', 'max_per_object': 3}) == [False] and
          state(scan(each), {'pattern': '.*', 'what': 'A sentence.', 'max_per_object': 2}) == [True])
    end = ['2026-12-22T10:00:05Z [membership] removal failed node=node-1 error=object store request failed']
    both = {'pattern': '.*', 'what': 'A sentence.', 'only_during': 'store-stopped', 'overlapping': 'node-stopped'}
    store, node, late = [(begin, begin + 10)], [(begin + 8, begin + 20)], [(begin + 50, begin + 60)]
    check('two windows must overlap', [state(scan(end), both, **w) for w in ({'store-stopped': store, 'node-stopped': node}, {'store-stopped': store, 'node-stopped': late},
          {'store-stopped': store}, {'node-stopped': node})] == [[False], [True], [True], [True]])
    two = Reader()
    for run_name in ('a', 'b'): two.read([alarm % (NS, OBJ, 'x')] * 2, 'test.log', run_name + '/node-1')
    two.finish()
    check('limits hold for each run of a call', state(two, {'pattern': '.*', 'what': 'A sentence.', 'max_total': 2, 'max_per_object': 2}) == [False])
    line = summary(run, compare(run, [], {}))
    check('the summary is one line without names', line.startswith('log-kinds v%d: 1 run, 1 log, 0 starts; 228 lines, 228 of coworkerd; 1 kind, 1 NEW; regular repeats: 1 kind, longest 11' % VERSION) and
          'node-' not in line and '\n' not in line, line)
    beside = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'known-kinds.json')
    if os.path.exists(beside):
        entries = load_list(beside)
        check('every entry of the list has a sentence', all(str(e.get('what') or '').strip() for e in entries))

    secret = scan(['[server] request failed: Authorization: Bearer abcdefgh12345678 token=q1w2e3r4t5 at https://user:pass9@store/x?X-Amz-Signature=deadbeef01'])
    text = json.dumps([list(secret.kinds), [s.example for s in secret.kinds.values()]])
    check('secrets are hidden', not re.search('abcdefgh|q1w2|pass9|deadbeef', text), text)
    example = next(iter(scan([INSTALL % (668, 1, 1, OBJ, MISSING)]).kinds.values())).example
    check('the example is short and its ids are cut', len(example) <= 200 and OBJ not in example and '95a75e\u2026' in example, example)
    nested = kinds('[refusal] {"treeId":"node-3.4-tree-39","source":"peerIngress","failure":{"code":"SERVER_DRAINING","reason":"the server is draining"}}')
    check('a nested failure gives its code', nested == ['[refusal] failure: SERVER_DRAINING | the server is draining'], nested)
    tags = kinds('[load-failed] {"nodeId":"node-1","servedBy":"node-2"}', '[process-rotation] {"event":"request","requestId":4,"processId":"d0","reason":"channel"}')
    check('the tag alone can be the sign', tags == ['[load-failed]', '[process-rotation] request reason: channel'], tags)
    broken = kinds('[do-log] {"event":"broken","object":"%s/%s/1/0","reason":"output gate","monoNs":194237418210437}' % (NS, OBJ))
    check('a broken object is a sign of trouble', broken == ['[do-log] broken reason: output gate'], broken)
    slots = kinds(*('[do-dispatch-refused] {"object":"%s/%s","processId":"d%d","generation":1,"status":503,"code":"DO_UNAVAILABLE","reason":"the durable process of this object (d%d) is not ready"}'
                    % (NS, OBJ, n, n) for n in (0, 1)))
    check('process slots are no part of the kind', len(slots) == 1, slots)
    check('a file without a coworkerd line is reported', scan(['2026-12-22T18:42:59.3899789Z PASS some-case (1.0 s)',
          '2026-12-23T03:19:35.0728398Z [command]/usr/bin/git version']).blind == ['test.log'])
    print('%s' % ('all checks passed' if not failures else '%d checks failed' % len(failures)))
    return 1 if failures else 0


# ---- The command ----------------------------------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('files', nargs='*', metavar='FILE')
    parser.add_argument('--list', default=os.path.join(os.path.dirname(os.path.abspath(__file__)), 'known-kinds.json'), help='the list (default: known-kinds.json beside this file)')
    parser.add_argument('--window', action='append', default=[], metavar='NAME=FROM..TO', help='a time span that "only_during" names; may be repeated')
    parser.add_argument('--json', action='store_true', help='the machine form')
    parser.add_argument('--learn', action='store_true', help='print entries for the new kinds, with an empty sentence')
    parser.add_argument('--summary', action='store_true', help='print one more line at the end, to paste')
    parser.add_argument('--others', type=int, default=0, metavar='N', help='also print the N most frequent lines without a sign of trouble')
    parser.add_argument('--self-test', action='store_true')
    args = parser.parse_args()
    if args.self_test: return self_test()
    try:
        entries = load_list(args.list) if os.path.exists(args.list) else []
        windows = parse_windows(args.window)
    except (ValueError, KeyError, re.error) as error:
        print('log-kinds: %s' % error, file=sys.stderr)
        return 2
    if not os.path.exists(args.list): print('log-kinds: no list at %s, every kind is NEW' % args.list, file=sys.stderr)
    names = {n for e in entries for n in ([e['only_during']] if isinstance(e.get('only_during'), str) else e.get('only_during', []))}
    for name in sorted(set(windows) - names - {'node-stopped'}): print('log-kinds: no entry of the list uses a window "%s"' % name, file=sys.stderr)
    reader = Reader()
    for name in args.files or ['-']:
        label = None
        if '=' in name and not os.path.exists(name): label, _, name = name.partition('=')
        try:
            if name == '-': reader.read((line.decode('utf-8', 'replace') for line in sys.stdin.buffer), name, label)
            else:
                with open(name, encoding='utf-8', errors='replace', newline='\n') as f: reader.read(f, name, label)
        except OSError as error:
            print('log-kinds: %s' % error, file=sys.stderr)
            return 2
    reader.finish()
    rows = compare(reader, entries, windows)
    new = [r for r in rows if r[3]]
    if args.learn:
        fresh = [{'kind': kind, 'what': '', 'issue': None} for kind, _, entry, _ in new if not entry]
        print(json.dumps(fresh, indent=2, ensure_ascii=False))
    elif args.json: print(json.dumps(as_json(reader, rows, entries), indent=2, ensure_ascii=False))
    else:
        print_table(reader, rows, entries, print, args.others)
        if args.summary: print(summary(reader, rows))
    return 1 if new else 2 if reader.blind else 0


if __name__ == '__main__':
    try: sys.exit(main())
    except BrokenPipeError: sys.exit(2)
