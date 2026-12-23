#!/usr/bin/env python3
"""Tests of stale-owner-records.py on small made-up nodes and listings.

    python3 scripts/test-stale-owner-records.py

Every test builds a data directory and a listing in a temporary directory, runs the script as an
operator would and looks at the exit status and the output. All ids are made up.
"""
import ast
import contextlib
import hashlib
import importlib.util
import io
import os
import shlex
import struct
import subprocess
import sys
import tempfile
import time
import unittest
import unittest.mock

SCRIPT = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'stale-owner-records.py')
NAMESPACE = 'a' * 64
OBJECT = 'b' * 64
SHARD = int(OBJECT[:16], 16) % 1024
COVERED = 'COVERED     '
REFUSED = 'DO NOT TOUCH'
LATER_SNAPSHOT = 'the bucket has a snapshot of a later term'


def load_script():
    """The script as a module (it does nothing when loaded)."""
    spec = importlib.util.spec_from_file_location('stale_owner_records', SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def script_setting(name):
    return getattr(load_script(), name)


def run_in_process(module, arguments):
    """main() of the loaded script with these arguments: its exit status, stdout and stderr."""
    out = io.StringIO()
    err = io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        status = module.main(arguments)
    return status, out.getvalue(), err.getvalue()


MOVE_HEADER = script_setting('MOVE_HEADER')
MOVE_CHECK = script_setting('MOVE_CHECK')
COMPARE = ('compare the target directory with this list also when the count is right: the count shows a stream '
           'that was to stay and is gone, not that everything that was to move arrived')
COMPARE_LINE = '# And %s.' % COMPARE
NOTHING_STAYS = hashlib.sha256(b'').hexdigest()[:12]
AS_ROOT = hasattr(os, 'geteuid') and os.geteuid() == 0


def digest_of(names):
    """The third field of --left: a short digest of the names that owner-records must still hold."""
    return hashlib.sha256('\n'.join(sorted(names)).encode()).hexdigest()[:12]


def check_words(line):
    """The words of the check command in a line of the list, without the sudo that a list made
    by root puts in front."""
    words = shlex.split(line[len(MOVE_CHECK):])
    return words[1:] if words[0] == 'sudo' else words
ASK = 'ask in the issues of the project (github.com/coworkerd/coworkerd/issues) before you touch anything'
NEW_LISTINGS = 'take two new complete listings of this bucket and run again'
NOT_SEEN = 'the listing does not show what this node itself saw in the bucket'


def may_be_missing(first, last, term, start):
    """The refusal that matters most, up to the advice."""
    return ('this node holds commits %d..%d of this database that may be missing from the selected history of '
            'the bucket (the cut of term %d begins at %d); they may have been confirmed to a client; other nodes '
            'may serve the database without them; leave the files as they are and report it in issue 1071'
            % (first, last, term, start))
DO_NOT_MOVE = 'Move nothing of a stream that is marked DO NOT TOUCH.'


def log(level, start, end, term):
    return 'log%d-%016x-%016x-%08x.ltx' % (level, start, end, term)


def snapshot(end, term):
    return 'snapshot-%016x-%08x.ltx' % (end, term)


def cut(start, term, previous):
    return 'cut-%016x-%08x-%08x' % (start, term, previous)


def summarized(object_lines):
    """The lines of objects with the two lines that --summarize adds after an empty line."""
    sizes = [int(line.split()[2]) for line in object_lines.splitlines()]
    return '%s\nTotal Objects: %d\n   Total Size: %d\n' % (object_lines, len(sizes), sum(sizes))


def stem_of(term, database=0, object_id=OBJECT, namespace=NAMESPACE):
    return 'do-%s-objects-%s-%08x-%08x' % (namespace, object_id, database, term)


def record_bytes(term, number, database=0, object_id=OBJECT, namespace=NAMESPACE, shard=None):
    """A record with the header that the node writes: the names and numbers of the stream, some
    fields that the script does not read, the length of the frames; then frames and a digest."""
    if shard is None:
        shard = int(object_id[:16], 16) % 1024
    frames = b'made-up frames'
    numbers = struct.pack('<IIQQ', database, shard, term, number)
    header = b'COWOWN01' + namespace.encode() + object_id.encode() + numbers + b'\0' * 37
    return header + struct.pack('<Q', len(frames)) + frames + b'\0' * 32


class Result:
    def __init__(self, process):
        self.status = process.returncode
        self.out = process.stdout
        self.err = process.stderr


class Node:
    """A stopped node's data directory and the listing of its bucket."""

    def __init__(self, directory):
        self.directory = directory
        self.data = os.path.join(directory, 'data')
        self.records = os.path.join(self.data, 'owner-records')
        os.makedirs(self.records)
        self.keys = []
        self.sizes = {}

    def write(self, name, content):
        with open(os.path.join(self.records, name), 'wb') as file:
            file.write(content)

    def recovery(self, term, numbers, **where):
        stem = stem_of(term, **where)
        text = stem + '.recovery\n' + ''.join('%s\n' % number for number in numbers)
        self.write(stem + '.recovery', text.encode())

    def record(self, term, number, **where):
        self.write('%s-%d.commit' % (stem_of(term, **where), number), record_bytes(term, number, **where))

    def stream(self, term, numbers, records, **where):
        """One stream: the five numbers of its .recovery file (None: no file) and its records."""
        if numbers is not None:
            self.recovery(term, numbers, **where)
        for number in records:
            self.record(term, number, **where)

    def holder(self, term, state=b'1', shard=SHARD, namespace=NAMESPACE):
        self.write('do-%s-shards-%d-terms-%08x.holder' % (namespace, shard, term), state + b'{"term":"made up"}')

    def bucket(self, *names, database=0, object_id=OBJECT, namespace=NAMESPACE, prefix='some/prefix/', size=464):
        for name in names:
            key = '%sdo/%s/objects/%s/%08x/%s' % (prefix, namespace, object_id, database, name)
            self.keys.append(key)
            self.sizes[key] = size

    def terms(self, *numbers, shard=SHARD, namespace=NAMESPACE, prefix='some/prefix/'):
        """Term records; a number given as a string like '1.end' is written as it is."""
        for number in numbers:
            name = number if isinstance(number, str) else '%08x' % number
            self.keys.append('%sdo/%s/shards/%d/terms/%s' % (prefix, namespace, shard, name))

    def object_lines(self):
        return ''.join('2026-12-23 05:53:31 %10d %s\n' % (self.sizes.get(key, 464), key) for key in self.keys)

    def listing_text(self):
        """A listing as `aws s3 ls --recursive --summarize` writes it."""
        return summarized(self.object_lines())

    def listing_paths(self):
        return [os.path.join(self.directory, 'listing-%d.txt' % number) for number in (1, 2)]

    def run(self, *options, listing=None, second=None):
        """Run the script on two listings: the same text twice, unless a second text is given."""
        first = self.listing_text() if listing is None else listing
        for path, text in zip(self.listing_paths(), (first, first if second is None else second)):
            with open(path, 'w') as file:
                file.write(text)
        command = [sys.executable, '-I', SCRIPT, *options, self.data, *self.listing_paths()]
        return Result(subprocess.run(command, capture_output=True, text=True))

    def check_move(self, target, *more):
        """The check of a finished move, with the two listings as they are now."""
        return self.run('--moved', target, *more)

    def move(self, target, *names):
        """What an operator does by hand: move some files of owner-records to the target."""
        for name in names:
            os.rename(os.path.join(self.records, name), os.path.join(target, name))


class Case(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        # The script prints the paths that it inspected, with links resolved.
        self.node = Node(os.path.realpath(self.temporary.name))

    def measured_stream(self, records=(1, 2, 3, 4)):
        """Term 2 handed out commits 1 to 4 and saw none of them in the bucket."""
        self.node.stream(2, (1, 4, 0, 0, 0), records)

    def measured_bucket(self):
        """The owner of term 3 wrote 1 to 4 as its own file and began at 5."""
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), log(1, 1, 4, 3))
        self.node.terms(1, '00000001.end', 2, '00000002.end', 3)

    def measured_case(self):
        self.measured_stream()
        self.measured_bucket()

    def assert_covered(self, result, streams=1):
        self.assertEqual((result.status, result.err), (0, ''), result.out)
        self.assertEqual(result.out.count(COVERED), streams, result.out)
        self.assertTrue(result.out.endswith('%d COVERED, 0 DO NOT TOUCH\n' % streams), result.out)
        self.assertNotIn(DO_NOT_MOVE, result.out)

    def assert_refused(self, result, reason):
        self.assertEqual((result.status, result.err), (1, ''), result.out)
        self.assertIn(REFUSED, result.out)
        self.assertIn(reason, result.out)
        self.assertIn('0 COVERED, 1 DO NOT TOUCH\n', result.out)
        self.assertTrue(result.out.endswith('\nStreams marked DO NOT TOUCH: 1. %s\n' % DO_NOT_MOVE), result.out)

    def assert_unusable(self, result, reason):
        self.assertEqual((result.status, result.out), (2, ''), result.err)
        self.assertIn(reason, result.err)


class CoveredStreams(Case):
    def test_the_measured_case_is_covered(self):
        self.measured_case()
        result = self.node.run()
        self.assert_covered(result)
        self.assertIn('registered 1 exposed 4 published 0 settled 0 basis 0 | 4 record files, last 4 |', result.out)
        self.assertIn('bucket: 1 to 4, oldest later cut at 5 in term 3', result.out)

    def test_a_snapshot_of_the_stream_s_own_term_covers(self):
        self.node.stream(3, (1, 6, 4, 0, 0), (5, 6))
        self.node.bucket(cut(1, 1, 0), snapshot(4, 3), log(0, 5, 6, 4), cut(7, 4, 1))
        self.node.terms(3, 4)
        self.assert_covered(self.node.run())

    def test_an_empty_file_that_the_verdict_does_not_use_is_no_reason(self):
        self.measured_case()
        self.node.terms(4)
        self.node.bucket(log(0, 5, 5, 4), size=0)
        self.assert_covered(self.node.run())

    def test_a_merged_file_that_spans_later_cuts_covers(self):
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), cut(7, 4, 3), log(1, 1, 8, 4))
        self.node.terms(2, 3, 4)
        result = self.node.run()
        self.assert_covered(result)
        self.assertIn('bucket: 1 to 8, oldest later cut at 5 in term 3', result.out)

    def test_an_older_published_part_in_front_is_covered(self):
        self.node.stream(10, (1, 333, 327, 0, 0), range(328, 334))
        self.node.bucket(cut(1, 1, 0), cut(334, 11, 10), log(0, 1, 197, 7), log(1, 198, 392, 13), cut(393, 13, 11))
        self.node.terms(7, 10, 11, 12, 13)
        self.assert_covered(self.node.run())

    def test_former_cut_removed_by_0_7_2_and_a_newer_cut_at_the_same_position_is_covered(self):
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), cut(5, 6, 1), log(1, 1, 4, 3))
        self.node.terms(2, 3, 4, 5, 6)
        self.assert_covered(self.node.run())

    def test_one_more_record_that_was_never_handed_out_is_covered_and_said_in_plain_words(self):
        self.measured_stream(records=(1, 2, 3, 4, 5))
        self.measured_bucket()
        result = self.node.run()
        self.assert_covered(result)
        self.assertIn('5 record files, last 5 (never handed out)', result.out)
        self.assertIn(' | record 5 was written and never handed out: it was never confirmed to a client; '
                      'it moves with the other files and stays in them\n', result.out)
        self.assertIn(stem_of(2) + '-5.commit\n', self.node.run('--files').out)

    def test_one_record_after_everything_published_is_covered(self):
        self.node.stream(2, (1, 4, 4, 0, 0), (5,))
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), log(0, 1, 4, 2))
        self.node.terms(2, 3)
        result = self.node.run()
        self.assert_covered(result)
        self.assertIn('1 record files, last 5 (never handed out)', result.out)

    def test_a_holder_file_of_a_later_term_does_not_matter(self):
        self.measured_case()
        self.node.terms(4)
        self.node.holder(4)
        self.assert_covered(self.node.run())

    def test_a_d1_database_is_judged_like_any_other(self):
        # docs/durable-data-format.md section 2: database 0 of the object whose id is the SHA-256
        # of the namespace id's 32 bytes followed by "name" and "database".
        example = hashlib.sha256(bytes(range(32)) + b'namedatabase').hexdigest()
        self.assertEqual(example, '6b1d5035c91891582ce47ec249b3401a4cea4af35f2f30d0e499c413691e6fc5')
        d1_object = hashlib.sha256(bytes.fromhex(NAMESPACE) + b'namedatabase').hexdigest()
        d1_shard = int(d1_object[:16], 16) % 1024
        self.node.stream(2, (1, 4, 0, 0, 0), (1, 2, 3, 4), object_id=d1_object)
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), log(1, 1, 4, 3), object_id=d1_object)
        self.node.terms(2, 3, shard=d1_shard)
        result = self.node.run()
        self.assert_covered(result)
        self.assertIn('object %s database 0 term 2' % d1_object, result.out)

    def test_a_database_with_65536_small_files_is_judged_in_seconds(self):
        count = 65536
        self.node.stream(2, (1, count, count - 1, 0, 0), (count,))
        self.node.bucket(cut(1, 1, 0), cut(count + 1, 3, 1), *[log(0, n, n, 3) for n in range(1, count + 1)])
        self.node.terms(2, 3)
        started = time.monotonic()
        result = self.node.run()
        seconds = time.monotonic() - started
        self.assert_covered(result)
        self.assertIn('bucket: 1 to %d,' % count, result.out)
        # A guard against a count that grows with the square of the files, not a measure of speed.
        self.assertLess(seconds, 60, 'took %.1f s' % seconds)


class StreamsNotJudged(Case):
    def test_a_settled_stream_is_counted_and_never_named(self):
        self.node.stream(2, (1, 4, 0, 4, 3), (1, 2))
        self.measured_bucket()
        result = self.node.run()
        self.assertEqual(result.status, 0)
        self.assertEqual(result.out, '0 streams with nothing open, 1 settled, 0 COVERED, 0 DO NOT TOUCH\n')
        self.assertEqual(self.node.run('--files').out, '')

    def test_a_stream_that_saw_everything_in_the_bucket_has_nothing_open(self):
        self.node.stream(2, (1, 4, 4, 0, 0), (3, 4))
        self.node.bucket(cut(5, 3, 1), log(0, 1, 4, 2))
        self.node.terms(2, 3)
        result = self.node.run()
        self.assertEqual(result.status, 0)
        self.assertEqual(result.out, '1 streams with nothing open, 0 settled, 0 COVERED, 0 DO NOT TOUCH\n')
        self.assertEqual(self.node.run('--files').out, '')


class RefusalsOfTheRule(Case):
    def refused_records(self, records, last):
        """Only one shape is allowed above L = 4: the single record 5."""
        self.measured_stream(records=records)
        self.measured_bucket()
        result = self.node.run()
        self.assert_refused(result, 'there are records up to %d: more than the one record that an owner can '
                            'leave above 4; %s' % (last, ASK))
        self.assertNotIn('never handed out', result.out)
        self.assertEqual(self.node.run('--files').out, '')

    def test_two_records_above_the_last_commit_handed_out(self):
        self.refused_records((1, 2, 3, 4, 5, 6), 6)

    def test_a_record_two_above_the_last_commit_handed_out_without_the_one_between(self):
        self.refused_records((1, 2, 3, 4, 6), 6)

    def test_the_record_after_the_last_commit_handed_out_and_one_further_up(self):
        self.refused_records((1, 2, 3, 4, 5, 7), 7)

    def test_a_snapshot_of_a_later_term_is_refused_even_when_it_covers(self):
        self.measured_stream()
        self.node.bucket(cut(5, 3, 1), snapshot(9, 3))
        self.node.terms(2, 3)
        result = self.node.run()
        self.assert_refused(result, LATER_SNAPSHOT + ': a 0.7.3 node settles such a stream by itself; '
                            'if it still refuses, do not move it')
        self.assertEqual(result.out.count(';'), 1, 'the snapshot must be the only reason: ' + result.out)

    def test_rollback_a_0_7_2_owner_removed_the_cut_that_a_0_7_3_snapshot_covers(self):
        # A, term 1, handed out commit 1; no partner kept it. B (0.7.3), term 2, began at 1, wrote
        # its own commit 1 and a snapshot of it. C (0.7.2), term 3, began at 2 and removed B's cut.
        # The cut of term 3 now looks like the oldest later one, at L + 1, and the snapshot covers
        # 1 to 1: but it is B's commit 1. A's commit 1 is nowhere else.
        self.node.stream(1, (1, 1, 0, 0, 0), (1,))
        self.node.bucket(snapshot(1, 2), cut(2, 3, 2))
        self.node.terms(1, 2, 3)
        result = self.node.run()
        self.assert_refused(result, LATER_SNAPSHOT)
        self.assertIn('bucket: 1 to 1, oldest later cut at 2 in term 3', result.out)
        self.assertEqual(self.node.run('--files').out, '')

    def test_the_same_history_before_the_0_7_2_owner_removed_the_cut(self):
        self.node.stream(1, (1, 1, 0, 0, 0), (1,))
        self.node.bucket(cut(1, 1, 0), cut(1, 2, 0), log(0, 1, 1, 2), snapshot(1, 2), cut(2, 3, 2))
        self.node.terms(1, 2, 3)
        self.assert_refused(self.node.run(), may_be_missing(1, 1, 2, 1))

    def test_next_owner_began_earlier_so_a_confirmed_commit_is_missing(self):
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), cut(3, 3, 1), log(0, 1, 2, 2), log(0, 3, 6, 3))
        self.node.terms(2, 3)
        self.assert_refused(self.node.run(), may_be_missing(3, 4, 3, 3))

    def test_next_owner_began_from_nothing(self):
        self.measured_stream()
        self.node.bucket(cut(1, 3, 0), log(0, 1, 6, 3))
        self.node.terms(2, 3)
        self.assert_refused(self.node.run(), may_be_missing(1, 4, 3, 1))

    def test_next_owner_began_later_than_the_last_commit_handed_out(self):
        self.measured_stream()
        self.node.bucket(cut(6, 3, 1), log(1, 1, 5, 3))
        self.node.terms(2, 3)
        self.assert_refused(self.node.run(), 'the oldest later cut (term 3) begins at 6, not at 5: ' + ASK)

    def test_former_cut_removed_by_0_7_2_and_a_newer_cut_at_another_position(self):
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), cut(6, 6, 1), log(1, 1, 5, 3))
        self.node.terms(2, 3, 4, 5, 6)
        self.assert_refused(self.node.run(), 'the oldest later cut (term 6) begins at 6, not at 5: ' + ASK)

    def test_a_still_later_cut_that_begins_before_the_last_commit_handed_out(self):
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), cut(3, 4, 1), log(0, 1, 2, 1), log(0, 3, 6, 4))
        self.node.terms(1, 2, 3, 4)
        self.assert_refused(self.node.run(), may_be_missing(3, 4, 4, 3))

    def test_a_late_cut_outside_the_selected_chain_is_refused_although_the_commits_are_there(self):
        # The cut of term 4 names term 2: a reader ignores the late cut of term 3, and the bucket
        # holds 3 and 4. The script draws a line from every cut, refuses, and says "may be".
        self.measured_stream()
        self.node.bucket(cut(1, 2, 0), cut(3, 3, 2), cut(5, 4, 2), log(0, 1, 4, 2))
        self.node.terms(2, 3, 4)
        self.assert_refused(self.node.run(), may_be_missing(3, 4, 3, 3))

    def test_the_commits_named_begin_after_what_this_node_saw_in_the_bucket(self):
        # published 10, exposed 12, a later cut at 5: the node alone may hold 11 and 12.
        self.node.stream(2, (1, 12, 10, 0, 0), (11, 12))
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), log(1, 1, 12, 2))
        self.node.terms(1, 2, 3)
        self.assert_refused(self.node.run(), may_be_missing(11, 12, 3, 5))

    def test_a_later_cut_at_or_before_what_this_node_saw_in_the_bucket_with_nothing_more_handed_out(self):
        self.node.stream(2, (1, 4, 4, 0, 0), (5,))
        self.node.bucket(cut(1, 1, 0), cut(3, 3, 1), log(0, 1, 4, 2))
        self.node.terms(2, 3)
        result = self.node.run()
        self.assert_refused(result, 'the cut of term 3 begins at 3, at or before commit 4 that this node saw in '
                            'the bucket: ' + ASK)
        self.assertNotIn('this node holds commits', result.out)

    def different_commits_of_term_3(self, with_its_cut):
        """Term 3 began at 3 and wrote other commits 3 and 4; term 4 began at 5 and names term 3."""
        self.measured_stream()
        cuts = [cut(1, 1, 0), cut(3, 3, 1), cut(5, 4, 3)] if with_its_cut else [cut(1, 1, 0), cut(5, 4, 3)]
        self.node.bucket(*cuts, log(0, 1, 2, 2), log(0, 3, 4, 3))
        self.node.terms(1, '00000001.end', 2, '00000002.end', 3, '00000003.end', 4)
        return self.node.run()

    def test_other_commits_of_the_next_owner_are_refused_when_its_cut_is_listed(self):
        self.assert_refused(self.different_commits_of_term_3(with_its_cut=True), may_be_missing(3, 4, 3, 3))

    def test_a_listing_without_the_line_of_a_cut_that_a_later_cut_names_is_refused(self):
        result = self.different_commits_of_term_3(with_its_cut=False)
        self.assert_refused(result, 'the listing lacks the cut of term 3 that the cut of term 4 names: '
                            + NEW_LISTINGS)
        self.assertIn('bucket: 1 to 4, oldest later cut at 5 in term 4', result.out)

    def test_a_named_cut_that_does_not_begin_before_the_cut_that_names_it(self):
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), cut(5, 4, 3), log(1, 1, 4, 3))
        self.node.terms(2, 3, 4)
        self.assert_refused(self.node.run(), 'the cut of term 3 does not begin before the cut of term 4 that '
                            'names it: ' + ASK)

    def test_an_empty_log_that_would_cover(self):
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1))
        self.node.bucket(log(1, 1, 4, 3), size=0)
        self.node.terms(2, 3)
        self.assert_refused(self.node.run(), 'empty file %s in the bucket: %s' % (log(1, 1, 4, 3), ASK))

    def test_an_empty_snapshot_that_would_cover(self):
        self.node.stream(3, (1, 6, 4, 0, 0), (5, 6))
        self.node.bucket(cut(1, 1, 0), log(0, 5, 6, 4), cut(7, 4, 1))
        self.node.bucket(snapshot(4, 3), size=0)
        self.node.terms(3, 4)
        self.assert_refused(self.node.run(), 'empty file %s in the bucket: %s' % (snapshot(4, 3), ASK))

    def test_an_empty_cut_of_a_later_term(self):
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), log(1, 1, 4, 3))
        self.node.bucket(cut(5, 3, 1), size=0)
        self.node.terms(2, 3)
        self.assert_refused(self.node.run(), 'empty file %s in the bucket: %s' % (cut(5, 3, 1), ASK))

    def test_two_different_cuts_of_one_term(self):
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), cut(5, 4, 1), cut(5, 4, 3), log(1, 1, 4, 3))
        self.node.terms(2, 3, 4)
        self.assert_refused(self.node.run(), 'two different cuts of term 4')

    def test_no_cut_of_a_later_term(self):
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), log(0, 1, 4, 2))
        self.node.terms(2, 3)
        self.assert_refused(self.node.run(), 'the bucket has no cut of a later term: no other node has opened '
                            'this database since; this node can still open it itself, nothing to do')

    def test_a_gap_in_the_files(self):
        self.measured_stream()
        self.node.bucket(cut(5, 3, 1), log(0, 1, 2, 2), log(0, 4, 4, 2))
        self.node.terms(2, 3)
        self.assert_refused(self.node.run(), 'the usable files of the bucket cover 1 to 2 only')

    def test_files_that_end_before_the_last_commit_handed_out(self):
        self.measured_stream()
        self.node.bucket(cut(5, 3, 1), log(0, 1, 3, 2))
        self.node.terms(2, 3)
        self.assert_refused(self.node.run(), 'cover 1 to 3 only')

    def test_a_covering_file_of_a_branch_that_was_given_up_does_not_count(self):
        self.node.stream(4, (1, 6, 0, 0, 0), (1, 2, 3, 4, 5, 6))
        self.node.bucket(cut(1, 1, 0), cut(5, 4, 2), cut(7, 5, 4), log(0, 1, 4, 2), log(0, 5, 8, 2))
        self.node.terms(2, 4, 5)
        self.assert_refused(self.node.run(), 'cover 1 to 4 only')

    def test_a_file_that_reaches_past_the_snapshot_of_a_higher_term_does_not_count(self):
        # The snapshot is of the stream's own term, so it is no reason by itself; the file of
        # term 1 reaches past its end and a reader would not use it (section 3, rule 4).
        self.node.stream(3, (1, 4, 0, 0, 0), (1, 2, 3, 4))
        self.node.bucket(cut(1, 1, 0), cut(5, 4, 1), snapshot(2, 3), log(0, 1, 4, 1))
        self.node.terms(3, 4)
        result = self.node.run()
        self.assert_refused(result, 'the usable files of the bucket cover 1 to 2 only')
        self.assertNotIn(LATER_SNAPSHOT, result.out)

    def test_the_term_is_the_newest_of_its_shard(self):
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), log(0, 1, 4, 2))
        self.node.terms(1, '00000001.end', 2, '00000002.end')
        self.assert_refused(self.node.run(), 'term 2 is the newest term of shard %d: no other node has taken the '
                            'shard since; this node can still serve it, nothing to do' % SHARD)

    def test_the_node_holds_the_holder_file_of_that_term(self):
        self.measured_case()
        self.node.holder(2)
        self.assert_refused(self.node.run(), 'this node is recorded as the holder of that term (%s): it served '
                            'the term alone and needs this journal when it takes the shard again; leave the files'
                            % ('do-%s-shards-%d-terms-00000002.holder' % (NAMESPACE, SHARD)))

    def test_another_kind_of_file_of_the_same_stream(self):
        self.measured_case()
        self.node.write(stem_of(2) + '.ranges', b'x')
        self.assert_refused(self.node.run(), 'other files of the same stream')

    def test_a_record_number_with_a_leading_zero_is_another_kind_of_file(self):
        self.measured_case()
        self.node.write(stem_of(2) + '-007.commit', b'x')
        self.assert_refused(self.node.run(), 'other files of the same stream')

    def test_records_but_nothing_handed_out(self):
        self.node.stream(2, (1, 0, 0, 0, 0), (1,))
        self.measured_bucket()
        self.assert_refused(self.node.run(), 'nothing was handed out, but there are records')

    def test_commits_handed_out_by_a_stream_that_is_not_registered(self):
        self.node.stream(2, (0, 4, 0, 0, 0), (1, 2, 3, 4))
        self.measured_bucket()
        self.assert_refused(self.node.run(), 'the stream is not registered')

    def test_an_unknown_file_in_the_database_directory(self):
        self.measured_case()
        self.node.bucket('log2-x')
        self.assert_refused(self.node.run(), 'unknown files in the bucket (log2-x): ' + ASK)

    def test_a_file_name_that_the_product_would_not_write_is_unknown(self):
        self.measured_case()
        self.node.bucket(log(0, 9, 8, 3))
        self.assert_refused(self.node.run(), 'unknown files in the bucket')

    def test_a_deletion_mark_of_the_database(self):
        self.node.stream(2, (1, 4, 0, 0, 0), (1, 2, 3, 4), database=1)
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), log(1, 1, 4, 3), database=1)
        self.node.keys.append('some/prefix/do/%s/objects/%s/facets/00000001.deleted' % (NAMESPACE, OBJECT))
        self.node.terms(2, 3)
        self.assert_refused(self.node.run(), 'deletion mark or request of this database')


class ShardAndTermRecords(Case):
    def test_the_term_record_of_the_stream_is_not_in_the_listing(self):
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), log(1, 1, 4, 3))
        self.node.terms(3)
        self.assert_unusable(self.node.run(), 'stream %s: the term record of term 2 of shard %d is not listed'
                             % (stem_of(2), SHARD))

    def test_term_records_of_another_shard_only(self):
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), log(1, 1, 4, 3))
        self.node.terms(2, 3, shard=SHARD + 1)
        self.assert_unusable(self.node.run(), 'the term record of term 2 of shard %d is not listed' % SHARD)

    def test_a_stream_of_a_namespace_that_the_listing_does_not_have_is_refused_by_itself(self):
        # The namespace may have been deleted with all its keys: no reason to refuse the run,
        # but nothing of that stream may be moved.
        gone = 'd' * 64
        self.measured_case()
        self.node.stream(2, (1, 4, 0, 0, 0), (1, 2, 3, 4), namespace=gone)
        result = self.node.run()
        self.assertEqual((result.status, result.err), (1, ''))
        self.assertIn('1 COVERED, 1 DO NOT TOUCH', result.out)
        self.assertIn('namespace %s object %s database 0 term 2' % (gone, OBJECT), result.out)
        self.assertIn('oldest later cut none | the listings have no key of the namespace of this stream: the '
                      'namespace was deleted, or this is not its bucket; %s\n' % ASK, result.out)

    def test_a_reason_about_the_listing_itself_is_the_only_one_that_is_printed(self):
        # Without the term record of term 4 the line could also say "begins at 6, not at 5" and
        # "cover 1 to 3 only: leave the files": advice that fits no listing that lacks lines.
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), cut(6, 4, 1), log(1, 1, 3, 4))
        self.node.terms(1, 2, 3)
        result = self.node.run()
        self.assert_refused(result, 'oldest later cut at 6 in term 4 | the listing has files of term 4 of this '
                            'database but not the term record of that term: %s\n' % NEW_LISTINGS)

    def test_a_listing_that_ends_before_the_term_record_of_the_later_cut(self):
        # The cut at 5 and the merged file are of term 4; the listing ends after terms/00000003.
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), cut(5, 4, 1), log(1, 1, 4, 4))
        self.node.terms(1, '00000001.end', 2, '00000002.end', 3)
        self.assert_refused(self.node.run(), 'the listing has files of term 4 of this database but not the term '
                            'record of that term: ' + NEW_LISTINGS)

    def test_a_covering_file_of_an_older_term_without_its_term_record(self):
        self.node.stream(3, (1, 4, 2, 0, 0), (3, 4))
        self.node.bucket(cut(1, 1, 0), log(0, 1, 2, 1), log(0, 3, 4, 4), cut(5, 4, 1))
        self.node.terms(3, 4)
        self.assert_refused(self.node.run(), 'the listing has files of term 1 of this database but not the term '
                            'record of that term')

    def test_the_end_of_a_later_term_alone_is_not_a_later_term(self):
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), log(1, 1, 4, 3))
        self.node.terms(2, '00000003.end')
        self.assert_refused(self.node.run(), 'the listing has files of term 3 of this database but not the term '
                            'record of that term')

    def test_an_unknown_shard_count_shows_as_a_shard_number_past_1023(self):
        self.measured_case()
        self.node.terms(1, shard=1024)
        self.assert_refused(self.node.run(), 'the listing has shard 1024 of this namespace')

    def test_a_shard_number_past_1023_counts_in_either_listing(self):
        self.measured_case()
        clean = self.node.listing_text()
        self.node.terms(1, shard=1024)
        odd = self.node.listing_text()
        for first, second in ((odd, clean), (clean, odd)):
            self.assert_refused(self.node.run(listing=first, second=second), 'the listing has shard 1024 of this '
                                'namespace')

    def test_an_empty_term_record_is_refused_in_either_listing(self):
        self.measured_case()
        clean = self.node.listing_text()
        key = 'do/%s/shards/%d/terms/00000003' % (NAMESPACE, SHARD)
        self.node.sizes['some/prefix/' + key] = 0
        odd = self.node.listing_text()
        for first, second in ((odd, odd), (odd, clean), (clean, odd)):
            self.assert_unusable(self.node.run(listing=first, second=second), '%s is empty in the listing: a node '
                                 'writes no empty term record; %s' % (key, ASK))

    def test_an_empty_term_record_of_a_shard_that_no_stream_or_holder_names_does_not_matter(self):
        self.measured_case()
        self.node.terms(1, shard=(SHARD + 1) % 1024)
        self.node.sizes[self.node.keys[-1]] = 0
        self.assert_covered(self.node.run())

    def test_a_record_written_for_another_shard(self):
        self.measured_stream(records=(1, 2, 3))
        self.node.write(stem_of(2) + '-4.commit', record_bytes(2, 4, shard=SHARD + 1))
        self.measured_bucket()
        self.assert_refused(self.node.run(), 'record 4 was written for shard %d, not %d' % (SHARD + 1, SHARD))

    def test_a_record_file_that_is_not_a_record(self):
        self.measured_stream(records=(1, 2, 3))
        self.node.write(stem_of(2) + '-4.commit', b'x')
        self.measured_bucket()
        self.assert_refused(self.node.run(), 'record 4 does not name this database')

    def test_a_record_that_is_shorter_than_its_header_says(self):
        self.measured_stream(records=(1, 2, 3))
        whole = record_bytes(2, 4)
        self.node.write(stem_of(2) + '-4.commit', whole[:-10])
        self.measured_bucket()
        self.assert_refused(self.node.run(), 'record 4 is %d bytes long, its header says %d: the file is not whole'
                            % (len(whole) - 10, len(whole)))

    def test_a_record_of_another_position_under_this_name(self):
        self.measured_stream(records=(1, 2, 3))
        self.node.write(stem_of(2) + '-4.commit', record_bytes(2, 5))
        self.measured_bucket()
        self.assert_refused(self.node.run(), 'record 4 does not name this stream and position')


class HalfStreams(Case):
    def test_records_without_their_recovery_file(self):
        self.node.stream(2, None, (1, 2))
        self.measured_bucket()
        result = self.node.run()
        self.assert_refused(result, 'its .recovery file is missing (a node says at its start: '
                            'owner record without its recovery journal): finish the move by the list that '
                            'was kept, or put the files back | records 2')
        self.assertEqual(self.node.run('--files').out, '')

    def test_a_recovery_file_without_the_records_it_handed_out(self):
        self.measured_stream(records=())
        self.measured_bucket()
        self.assert_refused(self.node.run(), 'record 1 is missing (a node says at its start: '
                            'missing exposed owner tail)')

    def test_a_hole_in_the_records(self):
        self.measured_stream(records=(1, 2, 4))
        self.measured_bucket()
        self.assert_refused(self.node.run(), 'record 3 is missing (a node says at its start: '
                            'gap in local owner history)')

    def test_a_stream_file_whose_name_is_not_understood(self):
        self.measured_bucket()
        self.node.write('do-short-objects-name-00000000-00000002.recovery', b'x')
        self.assert_refused(self.node.run(), 'name not understood')


class RecoveryFiles(Case):
    def refused_recovery(self, content, reason='its .recovery file cannot be read'):
        self.measured_stream()
        self.measured_bucket()
        self.node.write(stem_of(2) + '.recovery', content)
        result = self.node.run()
        self.assert_refused(result, reason)
        self.assertEqual(self.node.run('--files').out, '')

    def body(self, *fields):
        return (stem_of(2) + '.recovery\n' + ''.join('%s\n' % field for field in fields)).encode()

    def test_two_numbers_only(self):
        self.refused_recovery(self.body(1, 4))

    def test_six_numbers(self):
        self.refused_recovery(self.body(1, 4, 0, 0, 0, 0), 'not exactly five numbers')

    def test_no_newline_after_the_last_number(self):
        self.refused_recovery(self.body(1, 4, 0, 0, 0)[:-1], 'not exactly five numbers')

    def test_the_name_line_of_another_stream(self):
        self.refused_recovery(self.body(1, 4, 0, 0, 0).replace(b'00000002.recovery', b'00000003.recovery'),
                              'its first line is not its own name')

    def test_a_number_with_a_leading_zero(self):
        self.refused_recovery(self.body(1, '04', 0, 0, 0), 'a field that is not a number')

    def test_a_number_with_a_sign(self):
        self.refused_recovery(self.body(1, '+4', 0, 0, 0), 'a field that is not a number')

    def test_a_number_with_a_space(self):
        self.refused_recovery(self.body(1, ' 4', 0, 0, 0), 'a field that is not a number')

    def test_a_number_past_64_bits(self):
        self.refused_recovery(self.body(1, 2 ** 64, 0, 0, 0), 'a field that is not a number')

    def test_bytes_that_are_not_text(self):
        self.refused_recovery(b'\xff\xfe\x00')

    def test_registered_out_of_range(self):
        self.refused_recovery(self.body(2, 4, 0, 0, 0), 'do not fit together')

    def test_basis_out_of_range(self):
        self.refused_recovery(self.body(1, 4, 0, 4, 5), 'do not fit together')

    def test_settled_without_a_basis(self):
        self.refused_recovery(self.body(1, 4, 0, 4, 0), 'do not fit together')

    def test_settled_before_exposed(self):
        self.refused_recovery(self.body(1, 4, 0, 3, 3), 'settled lies before exposed or published')

    def test_a_facet_basis_on_database_0(self):
        self.refused_recovery(self.body(1, 4, 0, 4, 1), 'a facet basis on database 0')

    def test_a_superseded_basis_with_a_wrong_boundary(self):
        self.refused_recovery(self.body(1, 4, 0, 9, 4), 'a superseded basis with a wrong boundary')

    def test_a_link_in_place_of_the_file(self):
        self.measured_stream()
        self.measured_bucket()
        name = os.path.join(self.node.records, stem_of(2) + '.recovery')
        os.rename(name, os.path.join(self.node.directory, 'elsewhere'))
        os.symlink(os.path.join(self.node.directory, 'elsewhere'), name)
        self.assert_refused(self.node.run(), 'its .recovery file is not a regular file')


class NamesAndCommands(Case):
    def other_files(self):
        """Files that must never be named: a quiet stream, a refused stream, a later holder."""
        other = 'c' * 64
        self.node.stream(1, (1, 2, 2, 0, 0), (), object_id=other)
        self.node.stream(2, (1, 4, 0, 0, 0), (1, 2, 3, 4), object_id=other)
        self.node.bucket(cut(1, 1, 0), log(0, 1, 2, 1), object_id=other)
        self.node.terms(1, 2, 3, shard=int(other[:16], 16) % 1024)
        self.node.terms(4)
        self.node.holder(4)

    def expected_names(self):
        stem = stem_of(2)
        return ['%s-%d.commit' % (stem, number) for number in (1, 2, 3, 4)] + [stem + '.recovery']

    def test_files_names_exactly_the_recovery_file_and_every_record_of_the_covered_stream(self):
        self.measured_case()
        self.other_files()
        result = self.node.run('--files')
        self.assertEqual(result.status, 1)
        self.assertEqual(result.out.splitlines(), self.expected_names())

    def test_nothing_is_named_for_a_stream_that_must_not_be_touched(self):
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), cut(3, 3, 1), log(0, 1, 2, 2), log(0, 3, 6, 3))
        self.node.terms(2, 3)
        result = self.node.run('--files')
        self.assertEqual((result.status, result.out), (1, ''))
        self.assertEqual(result.err, 'Streams marked DO NOT TOUCH: 1. %s\n' % DO_NOT_MOVE)

    def test_the_report_counts_the_streams_that_must_not_be_touched_in_its_last_line(self):
        self.measured_case()
        self.other_files()
        result = self.node.run()
        self.assertEqual(result.status, 1)
        self.assertEqual(result.out.splitlines()[-2:], ['1 streams with nothing open, 0 settled, 1 COVERED, '
                         '1 DO NOT TOUCH', 'Streams marked DO NOT TOUCH: 1. ' + DO_NOT_MOVE])

    def test_the_commands_survive_spaces_and_quotes_in_both_paths(self):
        self.measured_case()
        self.other_files()
        spaced = os.path.join(self.node.directory, "node's data")
        os.rename(self.node.data, spaced)
        self.node.data = spaced
        target = os.path.join(self.node.directory, 'moved aside $HOME')
        os.mkdir(target)
        result = self.node.run('--mv', target)
        self.assertEqual(result.status, 1)
        lines = result.out.splitlines()
        self.assertEqual(lines[0], MOVE_HEADER)
        commands = [shlex.split(line) for line in lines[1:-3]]
        expected = [['mv', '-n', '--', os.path.join(spaced, 'owner-records', name), os.path.join(target, name)]
                    for name in self.expected_names()]
        self.assertEqual(commands, expected)
        self.assertTrue(lines[-3].startswith(MOVE_CHECK), lines[-3])
        staying = set(os.listdir(os.path.join(spaced, 'owner-records'))) - set(self.expected_names())
        self.assertEqual(len(staying), 7)
        self.assertEqual(check_words(lines[-3]), ['python3', SCRIPT, spaced, *self.node.listing_paths(), '--moved',
                                                  target, '--left', '2:6:' + digest_of(staying)])
        self.assertEqual(lines[-2], '# After the move owner-records must still hold 2 streams (6 files).')
        self.assertEqual(lines[-1], COMPARE_LINE)

    def test_the_list_of_commands_begins_with_a_line_that_says_to_keep_it(self):
        self.measured_case()
        target = os.path.join(self.node.directory, 'aside')
        os.mkdir(target)
        lines = self.node.run('--mv', target).out.splitlines()
        self.assertEqual(lines[0], '# Keep this list. It is the only record of what was moved; a stream moved only '
                         'in part can stop the node when it starts.')
        self.assertEqual([line.split()[0] for line in lines[1:-3]], ['mv'] * 5)

    def test_the_list_ends_with_the_command_that_checks_the_move_and_with_what_must_stay(self):
        self.measured_case()
        target = os.path.join(self.node.directory, 'aside')
        os.mkdir(target)
        check, stay, compare = self.node.run('--mv', target).out.splitlines()[-3:]
        self.assertEqual(compare, COMPARE_LINE)
        first, second = self.node.listing_paths()
        self.assertEqual(check, '# Before you start the node, run: %spython3 %s %s %s %s --moved %s --left 0:0:%s' % (
            'sudo ' if AS_ROOT else '', shlex.quote(SCRIPT), shlex.quote(self.node.data), shlex.quote(first),
            shlex.quote(second), shlex.quote(target), NOTHING_STAYS))
        self.assertEqual(stay, '# After the move owner-records must still hold 0 streams (0 files).')

    def test_nothing_to_move_prints_no_list_at_all(self):
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), cut(3, 3, 1), log(0, 1, 2, 2), log(0, 3, 6, 3))
        self.node.terms(2, 3)
        target = os.path.join(self.node.directory, 'aside')
        os.mkdir(target)
        result = self.node.run('--mv', target)
        self.assertEqual((result.status, result.out), (1, ''))

    def test_a_shell_that_runs_the_list_moves_exactly_the_covered_stream(self):
        self.measured_case()
        self.other_files()
        target = os.path.join(self.node.directory, 'moved aside')
        os.mkdir(target)
        before = set(os.listdir(self.node.records))
        script = self.node.run('--mv', target).out
        subprocess.run(['sh', '-e'], input=script, text=True, check=True)
        self.assertEqual(sorted(os.listdir(target)), sorted(self.expected_names()))
        self.assertEqual(set(os.listdir(self.node.records)), before - set(self.expected_names()))
        self.assertEqual(self.node.run('--files').out, '')
        check = check_words(script.splitlines()[-3])
        checked = subprocess.run([sys.executable, '-I'] + check[1:], capture_output=True, text=True)
        self.assertEqual((checked.returncode, checked.stderr), (0, ''))
        self.assertEqual(checked.stdout, 'moved completely and covered: %s (5 files)\n'
                         'owner-records holds 2 streams (6 files), with the names that the list says; %s\n'
                         % (stem_of(2), COMPARE)
                         + '1 streams moved completely and covered, 0 MOVED IN PART, 0 MOVED BUT NOT COVERED, '
                         '2 streams in owner-records with nothing found, 0 findings BROKEN there, 0 other '
                         'entries in %s\nthe move is complete and right; nothing was found that would stop the '
                         'node at its start\n' % target)

    def test_a_list_run_only_in_part_leaves_a_stream_that_is_refused_by_name(self):
        self.measured_case()
        target = os.path.join(self.node.directory, 'aside')
        os.mkdir(target)
        commands = self.node.run('--mv', target).out.splitlines()
        subprocess.run(['sh', '-e'], input='\n'.join(commands[:3]) + '\n', text=True, check=True)
        result = self.node.run()
        self.assert_refused(result, 'record 1 is missing (a node says at its start: gap in local owner history)')
        self.assertIn('object %s database 0 term 2' % OBJECT, result.out)

    def refused_target(self, target, reason):
        self.measured_case()
        self.assert_unusable(self.node.run('--mv', target), reason)

    def test_a_target_inside_the_data_directory_is_refused(self):
        target = os.path.join(self.node.data, 'aside')
        os.mkdir(target)
        self.refused_target(target, 'is inside the data directory')

    def test_the_data_directory_itself_as_target_is_refused(self):
        self.refused_target(self.node.data, 'is inside the data directory')

    def test_a_link_that_leads_into_the_data_directory_is_refused(self):
        target = os.path.join(self.node.directory, 'link')
        os.symlink(self.node.records, target)
        self.refused_target(target, 'is inside the data directory')

    def test_a_target_that_does_not_exist_is_refused(self):
        self.refused_target(os.path.join(self.node.directory, 'nowhere'), 'is not an existing directory')

    def test_a_target_that_is_a_file_is_refused(self):
        target = os.path.join(self.node.directory, 'file')
        open(target, 'w').close()
        self.refused_target(target, 'is not an existing directory')

    def test_a_target_inside_the_data_directory_spelled_in_another_letter_case(self):
        target = os.path.join(self.node.data, 'moved')
        os.mkdir(target)
        other_case = os.path.join(os.path.dirname(self.node.data), 'DATA', 'moved')
        if not os.path.isdir(other_case):
            self.skipTest('this file system tells letter cases apart')
        self.refused_target(other_case, 'is inside the data directory')

    def link_owner_records_to_another_place(self):
        real = os.path.join(self.node.directory, 'elsewhere')
        os.rename(self.node.records, real)
        os.symlink(real, self.node.records)
        return real

    def test_a_target_inside_the_real_owner_records_behind_a_link_is_refused(self):
        self.measured_case()
        real = self.link_owner_records_to_another_place()
        target = os.path.join(real, 'moved')
        os.mkdir(target)
        self.assert_unusable(self.node.run('--mv', target), 'is inside the data directory')

    def test_the_real_owner_records_behind_a_link_as_target_is_refused(self):
        self.measured_case()
        real = self.link_owner_records_to_another_place()
        self.assert_unusable(self.node.run('--mv', real), 'is inside the data directory')

    def test_a_target_inside_the_node_s_database_directory_behind_a_link_is_refused(self):
        self.measured_case()
        real = os.path.join(self.node.directory, 'databases')
        os.makedirs(os.path.join(real, 'aside'))
        os.symlink(real, os.path.join(self.node.data, 'do'))
        self.assert_unusable(self.node.run('--mv', os.path.join(real, 'aside')), 'is inside the data directory')

    def test_a_target_on_another_file_system_is_allowed_and_the_list_says_what_that_means(self):
        # A data directory that is a file system of its own has no other place outside it.
        self.measured_case()
        self.node.run()
        target = os.path.join(self.node.directory, 'aside')
        os.mkdir(target)
        module = load_script()
        real_stat = os.stat

        def stat_with_another_device(path, *more, **options):
            result = real_stat(path, *more, **options)
            if os.path.basename(path) != 'aside':
                return result
            return unittest.mock.Mock(st_dev=result.st_dev + 1, st_ino=result.st_ino, st_mode=result.st_mode)

        arguments = ['--mv', target, self.node.data, *self.node.listing_paths()]
        with unittest.mock.patch.object(module.os, 'stat', stat_with_another_device):
            status, out, err = run_in_process(module, arguments)
        self.assertEqual((status, err), (0, ''))
        lines = out.splitlines()
        self.assertEqual(lines[0], '# The target is on another file system: every move is a copy and a delete; run '
                         'the check of the finished move before you start the node.')
        self.assertEqual(lines[1], MOVE_HEADER)
        self.assertEqual([line.split()[0] for line in lines[2:-3]], ['mv'] * 5)

    def test_a_target_on_the_file_system_of_owner_records_gets_no_such_line(self):
        self.measured_case()
        target = os.path.join(self.node.directory, 'aside')
        os.mkdir(target)
        lines = self.node.run('--mv', target).out.splitlines()
        self.assertEqual(lines[0], MOVE_HEADER)
        self.assertNotIn('another file system', '\n'.join(lines))

    def test_the_commands_have_full_paths_also_when_the_call_had_relative_ones(self):
        self.measured_case()
        self.node.run()
        os.mkdir(os.path.join(self.node.directory, 'aside'))
        command = [sys.executable, '-I', SCRIPT, '--mv', 'aside', 'data', 'listing-1.txt', 'listing-2.txt']
        process = subprocess.run(command, capture_output=True, text=True, cwd=self.node.directory)
        self.assertEqual((process.returncode, process.stderr), (0, ''))
        here = os.path.realpath(self.node.directory)
        lines = process.stdout.splitlines()
        for line in lines[1:-3]:
            source, target = shlex.split(line)[3:]
            self.assertEqual(os.path.realpath(os.path.dirname(source)), os.path.join(here, 'data', 'owner-records'))
            self.assertEqual(os.path.realpath(os.path.dirname(target)), os.path.join(here, 'aside'))
            self.assertTrue(os.path.isabs(source) and os.path.isabs(target), line)
        check = check_words(lines[-3])
        self.assertEqual((check[5], check[7:]), ('--moved', ['--left', '0:0:' + NOTHING_STAYS]))
        self.assertTrue(all(os.path.isabs(word) for word in check[1:5] + check[6:7]), check)

    def test_the_paths_that_are_printed_are_the_places_that_were_inspected(self):
        # A/link leads to B/sub: "A/link/../node" is B/node for the system, and A/node for whoever
        # only shortens the letters. A/node and A/save exist too, and must not be named.
        self.measured_case()
        self.node.run()
        base = self.node.directory
        os.makedirs(os.path.join(base, 'B', 'sub'))
        os.makedirs(os.path.join(base, 'B', 'save'))
        os.makedirs(os.path.join(base, 'A', 'node', 'owner-records'))
        os.makedirs(os.path.join(base, 'A', 'save'))
        os.rename(self.node.data, os.path.join(base, 'B', 'node'))
        os.symlink(os.path.join(base, 'B', 'sub'), os.path.join(base, 'A', 'link'))
        data = os.path.join(base, 'A', 'link', '..', 'node')
        target = os.path.join(base, 'A', 'link', '..', 'save')
        listings = [os.path.join(base, 'A', 'link', '..', '..', name) for name in ('listing-1.txt', 'listing-2.txt')]
        self.assertTrue(os.path.samefile(data, os.path.join(base, 'B', 'node')))
        self.assertFalse(os.path.samefile(data, os.path.join(base, 'A', 'node')))
        command = [sys.executable, '-I', SCRIPT, '--mv', target, data, *listings]
        process = subprocess.run(command, capture_output=True, text=True)
        self.assertEqual((process.returncode, process.stderr), (0, ''))
        lines = process.stdout.splitlines()
        self.assertEqual(len(lines), 9)
        for line in lines[1:-3]:
            source, destination = shlex.split(line)[3:]
            self.assertTrue(os.path.samefile(os.path.dirname(source), os.path.join(data, 'owner-records')), source)
            self.assertTrue(os.path.samefile(os.path.dirname(destination), target), destination)
            self.assertTrue(os.path.exists(source), source)
        check = check_words(lines[-3])
        self.assertTrue(os.path.samefile(check[2], data))
        self.assertTrue(os.path.samefile(check[3], listings[0]) and os.path.samefile(check[4], listings[1]))
        self.assertTrue(os.path.samefile(check[6], target))
        self.assertNotIn(os.path.join(base, 'A', 'node'), process.stdout)
        self.assertNotIn(os.path.join(base, 'A', 'save'), process.stdout)
        self.assertNotIn('..', process.stdout)

    def test_a_message_names_the_place_that_was_inspected(self):
        base = self.node.directory
        os.makedirs(os.path.join(base, 'B', 'sub'))
        os.makedirs(os.path.join(base, 'A'))
        os.symlink(os.path.join(base, 'B', 'sub'), os.path.join(base, 'A', 'link'))
        os.makedirs(os.path.join(base, 'B', 'save'))
        open(os.path.join(base, 'B', 'save', 'something'), 'w').close()
        self.refused_target(os.path.join(base, 'A', 'link', '..', 'save'), '(%s holds something)'
                            % os.path.join(base, 'B', 'save'))

    def test_a_list_made_by_root_has_sudo_before_its_check_command(self):
        self.measured_case()
        self.node.run()
        target = os.path.join(self.node.directory, 'aside')
        os.mkdir(target)
        module = load_script()
        arguments = ['--mv', target, self.node.data, *self.node.listing_paths()]
        for user, beginning in ((0, 'sudo python3 '), (1000, 'python3 ')):
            with unittest.mock.patch.object(module.os, 'geteuid', return_value=user):
                status, out, _ = run_in_process(module, arguments)
            self.assertEqual(status, 0)
            self.assertTrue(out.splitlines()[-3].startswith(MOVE_CHECK + beginning), out.splitlines()[-3])

    def refused_because_not_empty(self, entry, is_directory=False):
        """mv -n would skip or misplace a file and go on: the stream would be split."""
        target = os.path.join(self.node.directory, 'aside')
        os.mkdir(target)
        if is_directory:
            os.mkdir(os.path.join(target, entry))
        else:
            open(os.path.join(target, entry), 'w').close()
        self.refused_target(target, 'the target directory must be empty: make a new one for this move')

    def test_a_target_that_already_holds_a_middle_record_is_refused(self):
        self.refused_because_not_empty(stem_of(2) + '-2.commit')

    def test_a_target_that_already_holds_the_recovery_file_is_refused(self):
        self.refused_because_not_empty(stem_of(2) + '.recovery')

    def test_a_target_with_a_directory_that_has_the_name_of_a_file_to_move_is_refused(self):
        self.refused_because_not_empty(stem_of(2) + '-2.commit', is_directory=True)

    def test_a_target_with_a_hidden_file_is_refused_and_the_file_is_named(self):
        target = os.path.join(self.node.directory, 'made in the Finder')
        os.mkdir(target)
        open(os.path.join(target, '.DS_Store'), 'w').close()
        self.refused_target(target, 'the target directory must be empty: make a new one for this move (%s holds '
                            '.DS_Store)' % target)


class CheckOfAFinishedMove(Case):
    """--moved DIR says "the move is complete and right" only if everything in DIR is a covered
    stream, whole, and everything left in owner-records is whole."""

    OTHER = 'c' * 64
    OTHER_SHARD = int(OTHER[:16], 16) % 1024

    def setUp(self):
        super().setUp()
        self.target = os.path.join(self.node.directory, 'moved aside')
        os.mkdir(self.target)
        self.stem = stem_of(2)
        self.journal = self.stem + '.recovery'
        self.commits = ['%s-%d.commit' % (self.stem, number) for number in (1, 2, 3, 4)]

    def names_of(self, term, numbers, **where):
        stem = stem_of(term, **where)
        return [stem + '.recovery'] + ['%s-%d.commit' % (stem, number) for number in numbers]

    def other_covered_stream(self):
        self.node.stream(2, (1, 4, 0, 0, 0), (1, 2, 3, 4), object_id=self.OTHER)
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), log(1, 1, 4, 3), object_id=self.OTHER)
        self.node.terms(1, 2, 3, shard=self.OTHER_SHARD)
        return self.names_of(2, (1, 2, 3, 4), object_id=self.OTHER)

    def summary(self, complete=0, in_part=0, not_covered=0, nothing_found=0, broken=0, foreign=0):
        return ('%d streams moved completely and covered, %d MOVED IN PART, %d MOVED BUT NOT COVERED, %d streams '
                'in owner-records with nothing found, %d findings BROKEN there, %d other entries in %s\n'
                % (complete, in_part, not_covered, nothing_found, broken, foreign, self.target))

    def assert_right(self, result, **counts):
        self.assertEqual((result.status, result.err), (0, ''), result.out)
        self.assertTrue(result.out.endswith(self.summary(**counts) + 'the move is complete and right; nothing was '
                                            'found that would stop the node at its start\n'), result.out)
        self.assertNotIn('will start', result.out)

    def assert_wrong(self, result, *texts, **counts):
        self.assertEqual((result.status, result.err), (1, ''), result.out)
        for text in texts:
            self.assertIn(text, result.out)
        self.assertTrue(result.out.endswith(self.summary(**counts) + 'do not start the node before this is put '
                                            'right\n'), result.out)
        self.assertNotIn('the move is complete and right', result.out)

    def assert_in_part(self, result, *texts):
        self.assert_wrong(result, 'MOVED IN PART: %s: ' % self.stem, *texts, in_part=1)

    # ---- right

    def test_a_complete_move_of_a_covered_stream(self):
        self.measured_case()
        self.node.move(self.target, self.journal, *self.commits)
        result = self.node.check_move(self.target)
        self.assert_right(result, complete=1)
        self.assertTrue(result.out.startswith('moved completely and covered: %s (5 files)\n' % self.stem))

    def test_a_right_move_of_two_covered_streams(self):
        self.measured_case()
        other = self.other_covered_stream()
        self.node.move(self.target, self.journal, *self.commits, *other)
        self.assert_right(self.node.check_move(self.target), complete=2)

    def test_a_covered_stream_moved_and_a_refused_stream_left_whole(self):
        self.measured_case()
        self.node.stream(2, (1, 4, 0, 0, 0), (1, 2, 3, 4), object_id=self.OTHER)
        self.node.bucket(cut(1, 1, 0), log(0, 1, 2, 1), object_id=self.OTHER)
        self.node.terms(1, 2, 3, shard=self.OTHER_SHARD)
        self.assertIn('1 COVERED, 1 DO NOT TOUCH', self.node.run().out)
        self.node.move(self.target, self.journal, *self.commits)
        self.assert_right(self.node.check_move(self.target), complete=1, nothing_found=1)

    def test_streams_with_nothing_open_and_settled_ones_that_stayed_are_whole(self):
        self.measured_case()
        self.node.stream(1, (1, 0, 0, 0, 0), ())
        self.node.stream(2, (1, 9, 9, 9, 2), (), object_id=self.OTHER)
        self.node.move(self.target, self.journal, *self.commits)
        self.assert_right(self.node.check_move(self.target), complete=1, nothing_found=2)

    # ---- moved in part

    def test_only_the_recovery_file_was_moved(self):
        self.measured_case()
        self.node.move(self.target, self.journal)
        self.assert_in_part(self.node.check_move(self.target),
                            'still in owner-records: %s and 1 more; ' % ', '.join(self.commits[:3]),
                            'in %s: %s; move the rest or put these back' % (self.target, self.journal))

    def test_only_the_records_were_moved(self):
        self.measured_case()
        self.node.move(self.target, *self.commits)
        self.assert_in_part(self.node.check_move(self.target), 'still in owner-records: %s; ' % self.journal,
                            'in %s: %s and 1 more; move the rest' % (self.target, ', '.join(self.commits[:3])))

    def test_a_middle_record_was_left(self):
        self.measured_case()
        self.node.move(self.target, self.journal, self.commits[0], self.commits[2], self.commits[3])
        self.assert_in_part(self.node.check_move(self.target), 'still in owner-records: %s; ' % self.commits[1])

    def test_the_one_record_above_published_was_moved_and_the_recovery_file_left(self):
        # A rerun of the main mode cannot see this: the stream then looks like one with nothing
        # open, and the node starts with it. The check sees it, because the stem has a file here.
        self.node.stream(2, (1, 4, 4, 0, 0), (5,))
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), log(0, 1, 4, 2))
        self.node.terms(2, 3)
        self.node.move(self.target, self.stem + '-5.commit')
        self.assertEqual(self.node.run().out, '1 streams with nothing open, 0 settled, 0 COVERED, 0 DO NOT TOUCH\n')
        self.assert_in_part(self.node.check_move(self.target), 'still in owner-records: %s; ' % self.journal,
                            'in %s: %s-5.commit; move the rest or put these back' % (self.target, self.stem))

    def test_a_record_that_is_in_neither_directory(self):
        self.measured_case()
        self.node.move(self.target, self.journal, *self.commits)
        os.remove(os.path.join(self.target, self.commits[2]))
        self.assert_in_part(self.node.check_move(self.target), 'record 3 is in neither directory; ', ASK)

    def test_a_recovery_file_that_is_in_neither_directory(self):
        self.measured_case()
        self.node.move(self.target, *self.commits)
        os.remove(os.path.join(self.node.records, self.journal))
        self.assert_in_part(self.node.check_move(self.target), 'its .recovery file is in neither directory; ', ASK)

    def test_one_stream_complete_and_another_in_part(self):
        self.measured_case()
        other = self.other_covered_stream()
        self.node.move(self.target, self.journal, *self.commits, other[0])
        result = self.node.check_move(self.target)
        self.assert_wrong(result, 'moved completely and covered: %s (5 files)\n' % self.stem,
                          'MOVED IN PART: %s: still in owner-records: ' % stem_of(2, object_id=self.OTHER),
                          complete=1, in_part=1)

    # ---- moved but not covered

    def test_half_of_another_stream_left_behind_is_broken_in_owner_records(self):
        # Stream X is completely in the target. Of stream Y the .recovery file went to a mistyped
        # directory and its four records stayed: the node stops at its start.
        self.measured_case()
        other = self.other_covered_stream()
        self.node.move(self.target, self.journal, *self.commits)
        mistyped = os.path.join(self.node.directory, 'moved asdie')
        os.mkdir(mistyped)
        self.node.move(mistyped, other[0])
        self.assert_wrong(self.node.check_move(self.target),
                          'BROKEN IN owner-records: the node will not start: %s: its .recovery file is missing (a '
                          'node says at its start: owner record without its recovery journal)'
                          % stem_of(2, object_id=self.OTHER), complete=1, broken=1)

    def test_streams_that_were_on_no_list_must_be_put_back(self):
        # Everything that looks like a stream was moved: the covered one, a settled one, one
        # with nothing open and one that the main mode marks DO NOT TOUCH.
        settled, quiet, refused = 'c' * 64, 'd' * 64, 'e' * 64
        self.measured_case()
        self.node.stream(4, (1, 7, 7, 7, 2), (), object_id=settled)
        self.node.stream(4, (1, 9, 9, 0, 0), (), object_id=quiet)
        self.node.bucket(cut(1, 1, 0), log(0, 1, 9, 4), object_id=quiet)
        self.node.terms(4, shard=int(quiet[:16], 16) % 1024)
        self.node.stream(4, (1, 6, 2, 0, 0), (3, 4, 5, 6), object_id=refused)
        self.node.bucket(cut(1, 1, 0), log(0, 1, 2, 4), object_id=refused)
        self.node.terms(4, 5, shard=int(refused[:16], 16) % 1024)
        self.assertIn('1 streams with nothing open, 1 settled, 1 COVERED, 1 DO NOT TOUCH', self.node.run().out)
        self.node.move(self.target, *os.listdir(self.node.records))
        back = 'MOVED BUT NOT COVERED: put these files back: %s; %s: %s\n'
        refused_names = self.names_of(4, (3, 4, 5, 6), object_id=refused)
        result = self.node.check_move(self.target)
        self.assert_wrong(
            result,
            'moved completely and covered: %s (5 files)\n' % self.stem,
            back % (stem_of(4, object_id=settled) + '.recovery', stem_of(4, object_id=settled),
                    'it is settled: its .recovery file is a decision of the node and must stay'),
            back % (stem_of(4, object_id=quiet) + '.recovery', stem_of(4, object_id=quiet),
                    'nothing of it was open: no list names such a stream'),
            back % ('%s and 2 more' % ', '.join(sorted(refused_names)[:3]), stem_of(4, object_id=refused),
                    'the bucket has no cut of a later term: no other node has opened this database since; the '
                    'usable files of the bucket cover 1 to 2 only: the bucket does not hold all of this stream'),
            complete=1, not_covered=3)
        self.assertNotIn('nothing to do', result.out)
        self.assertNotIn('leave the files', result.out)

    def test_a_stream_of_a_term_that_the_node_served_alone_must_be_put_back(self):
        # The stream is in the target, its .holder file stayed: the return from that term
        # needs the journal.
        self.measured_case()
        self.node.holder(2)
        self.node.move(self.target, self.journal, *self.commits)
        result = self.node.check_move(self.target)
        self.assert_wrong(result, 'MOVED BUT NOT COVERED: put these files back: %s and 2 more; %s: this node is '
                          'recorded as the holder of that term' % (', '.join(self.commits[:3]), self.stem),
                          'needs this journal when it takes the shard again\n', not_covered=1)
        self.assertNotIn('leave the files', result.out)

    def test_records_in_the_target_that_are_empty_files(self):
        self.measured_case()
        self.node.move(self.target, self.journal, *self.commits)
        for name in self.commits:
            open(os.path.join(self.target, name), 'w').close()
        self.assert_wrong(self.node.check_move(self.target), '; %s: record 1 does not name this database\n'
                          % self.stem, not_covered=1)

    def test_a_record_in_the_target_that_is_cut_short(self):
        self.measured_case()
        self.node.move(self.target, self.journal, *self.commits)
        path = os.path.join(self.target, self.commits[1])
        whole = open(path, 'rb').read()
        with open(path, 'wb') as file:
            file.write(whole[:210])
        self.assert_wrong(self.node.check_move(self.target), 'record 2 is 210 bytes long, its header says %d: the '
                          'file is not whole' % len(whole), not_covered=1)

    # ---- what stayed is counted

    def test_without_the_count_of_the_list_the_check_prints_what_it_finds(self):
        self.measured_case()
        self.node.stream(1, (1, 0, 0, 0, 0), ())
        self.node.move(self.target, self.journal, *self.commits)
        result = self.node.check_move(self.target)
        self.assert_right(result, complete=1, nothing_found=1)
        self.assertIn('owner-records holds 1 streams (1 files): compare this with the last lines of the list; files '
                      'that were taken to any other place are not seen here\n', result.out)

    def test_a_stream_taken_to_a_third_directory_shows_in_the_count_of_the_list(self):
        # The right move, and besides it a refused stream went to another place: nothing of it
        # is left anywhere that the check looks.
        self.measured_case()
        self.node.stream(2, (1, 4, 0, 0, 0), (1, 2, 3, 4), object_id=self.OTHER)
        self.node.bucket(cut(1, 1, 0), log(0, 1, 2, 1), object_id=self.OTHER)
        self.node.terms(1, 2, 3, shard=self.OTHER_SHARD)
        lines = self.node.run('--mv', self.target).out.splitlines()
        self.assertEqual(lines[-2], '# After the move owner-records must still hold 1 streams (5 files).')
        left = shlex.split(lines[-3])[-2:]
        stays = self.names_of(2, (1, 2, 3, 4), object_id=self.OTHER)
        self.assertEqual(left, ['--left', '1:5:' + digest_of(stays)])
        self.node.move(self.target, self.journal, *self.commits)
        self.assert_right(self.node.check_move(self.target, *left), complete=1, nothing_found=1)
        third = os.path.join(self.node.directory, 'third')
        os.mkdir(third)
        self.node.move(third, *self.names_of(2, (1, 2, 3, 4), object_id=self.OTHER))
        result = self.node.check_move(self.target, *left)
        self.assertEqual((result.status, result.err), (1, ''))
        self.assertIn('NOT WHAT THE LIST SAYS: owner-records holds 0 streams (0 files), the list says 1 streams '
                      '(5 files): files of a stream were taken to another place or brought in; find them\n',
                      result.out)
        self.assertTrue(result.out.endswith('do not start the node before this is put right\n'))

    def three_streams_of_five_files(self):
        """Two covered streams and a refused one, five files each; the list moves the covered ones."""
        refused = 'e' * 64
        self.measured_case()
        covered = self.other_covered_stream()
        self.node.stream(4, (1, 6, 2, 0, 0), (3, 4, 5, 6), object_id=refused)
        self.node.bucket(cut(1, 4, 0), log(0, 1, 2, 4), object_id=refused)
        self.node.terms(4, shard=int(refused[:16], 16) % 1024)
        lines = self.node.run('--mv', self.target).out.splitlines()
        left = shlex.split(lines[-3])[-2:]
        self.assertEqual(lines[-2], '# After the move owner-records must still hold 1 streams (5 files).')
        return covered, self.names_of(4, (3, 4, 5, 6), object_id=refused), left

    def test_the_right_number_of_streams_and_files_with_other_names_is_not_what_the_list_says(self):
        # Only the first covered stream was moved; the refused one, with as many files, went to
        # a third directory: one stream of five files stays, as announced, but it is another.
        _, refused, left = self.three_streams_of_five_files()
        self.node.move(self.target, self.journal, *self.commits)
        third = os.path.join(self.node.directory, 'third')
        os.mkdir(third)
        self.node.move(third, *refused)
        result = self.node.check_move(self.target, *left)
        self.assertEqual((result.status, result.err), (1, ''))
        self.assertIn('NOT WHAT THE LIST SAYS: owner-records holds 1 streams (5 files), as many as the list says, '
                      'but not with the names that were to stay: a file that was to stay is gone and another one '
                      'stayed, or a .holder file was taken away or brought in; compare owner-records and the '
                      'target directory with the list\n', result.out)
        self.assertTrue(result.out.endswith('do not start the node before this is put right\n'))

    def test_the_same_move_done_right_is_what_the_list_says(self):
        covered, _, left = self.three_streams_of_five_files()
        self.node.move(self.target, self.journal, *self.commits, *covered)
        result = self.node.check_move(self.target, *left)
        self.assert_right(result, complete=2, nothing_found=1)
        self.assertIn('owner-records holds 1 streams (5 files), with the names that the list says; ', result.out)

    def test_a_holder_file_that_was_taken_away_is_not_what_the_list_says(self):
        self.measured_case()
        self.node.terms(7)
        self.node.holder(7)
        left = shlex.split(self.node.run('--mv', self.target).out.splitlines()[-3])[-2:]
        self.node.move(self.target, self.journal, *self.commits)
        self.assert_right(self.node.check_move(self.target, *left), complete=1)
        os.rename(os.path.join(self.node.records, 'do-%s-shards-%d-terms-00000007.holder' % (NAMESPACE, SHARD)),
                  os.path.join(self.node.directory, 'a holder file'))
        result = self.node.check_move(self.target, *left)
        self.assertEqual((result.status, result.err), (1, ''))
        self.assertIn('NOT WHAT THE LIST SAYS: owner-records holds 0 streams (0 files), as many as the list says, '
                      'but not with the names that were to stay', result.out)

    def test_the_count_of_the_list_has_three_fields_and_goes_with_the_check_only(self):
        self.measured_case()
        self.node.move(self.target, self.journal, *self.commits)
        for left in ('5', '1:x', '01:5:' + NOTHING_STAYS, '-1:5:' + NOTHING_STAYS, '0:0:XYZ', '0:0:' + 'A' * 12):
            result = self.node.check_move(self.target, '--left=' + left)
            self.assertEqual((result.status, result.out), (2, ''), left)
        self.assertEqual(self.node.run('--left', '0:0:' + NOTHING_STAYS).status, 2)
        self.assert_right(self.node.check_move(self.target, '--left', '0:0:' + NOTHING_STAYS), complete=1)

    def test_the_count_of_a_list_of_an_older_version_is_refused_with_a_sentence(self):
        self.measured_case()
        self.node.move(self.target, self.journal, *self.commits)
        result = self.node.check_move(self.target, '--left', '0:0')
        self.assertEqual((result.status, result.out), (2, ''))
        self.assertIn('a list with two numbers only is of an older version of this script: make the list again',
                      result.err)

    def test_a_covered_stream_that_went_to_a_third_directory_does_not_show_in_the_count(self):
        # Two covered streams on the list; one arrived, the other went somewhere else entirely.
        # owner-records holds what the list says, so the count is right: the check says to
        # compare the target with the list all the same.
        self.measured_case()
        other = self.other_covered_stream()
        left = shlex.split(self.node.run('--mv', self.target).out.splitlines()[-3])[-2:]
        self.assertEqual(left, ['--left', '0:0:' + NOTHING_STAYS])
        third = os.path.join(self.node.directory, 'third')
        os.mkdir(third)
        self.node.move(self.target, self.journal, *self.commits)
        self.node.move(third, *other)
        result = self.node.check_move(self.target, *left)
        self.assert_right(result, complete=1)
        self.assertIn('owner-records holds 0 streams (0 files), with the names that the list says; %s\n' % COMPARE,
                      result.out)

    # ---- what stayed must let the node start

    def test_a_stream_that_stayed_with_a_hole_in_its_records(self):
        self.measured_case()
        other = self.other_covered_stream()
        self.node.move(self.target, self.journal, *self.commits)
        os.remove(os.path.join(self.node.records, other[2]))
        self.assert_wrong(self.node.check_move(self.target),
                          'BROKEN IN owner-records: the node will not start: %s: record 2 is missing (a node says '
                          'at its start: gap in local owner history)' % stem_of(2, object_id=self.OTHER),
                          complete=1, broken=1)

    def test_a_stream_that_stayed_with_two_records_above_the_last_commit_handed_out(self):
        self.measured_case()
        self.node.stream(2, (1, 4, 0, 0, 0), (1, 2, 3, 4, 5, 6), object_id=self.OTHER)
        self.node.bucket(cut(1, 1, 0), object_id=self.OTHER)
        self.node.terms(2, shard=self.OTHER_SHARD)
        self.node.move(self.target, self.journal, *self.commits)
        self.assert_wrong(self.node.check_move(self.target), 'BROKEN IN owner-records: the node will not start: %s: '
                          'there are records up to 6' % stem_of(2, object_id=self.OTHER), complete=1, broken=1)

    def left_behind(self, records=(1, 2, 3, 4), numbers=(1, 4, 0, 0, 0)):
        """One good move, and another stream that stays in owner-records."""
        self.measured_case()
        self.node.stream(2, numbers, records, object_id=self.OTHER)
        self.node.bucket(cut(1, 1, 0), log(0, 1, max(numbers[2], 1), 1), object_id=self.OTHER)
        self.node.terms(1, 2, shard=self.OTHER_SHARD)
        self.node.move(self.target, self.journal, *self.commits)
        return stem_of(2, object_id=self.OTHER)

    def broken(self, text):
        return 'BROKEN IN owner-records: the node will not start: ' + text

    def test_a_stream_that_stayed_with_a_record_cut_short(self):
        # The numbers still run 1 to 4: only the length gives it away, as it does at the start.
        stem = self.left_behind()
        path = os.path.join(self.node.records, stem + '-2.commit')
        whole = open(path, 'rb').read()
        with open(path, 'wb') as file:
            file.write(whole[:210])
        self.assert_wrong(self.node.check_move(self.target), self.broken('%s: record 2 is 210 bytes long, its '
                          'header says %d: the file is not whole\n' % (stem, len(whole))), complete=1, broken=1)

    def test_a_stream_that_stayed_with_a_record_of_another_stream_under_its_name(self):
        stem = self.left_behind()
        self.node.write(stem + '-3.commit', record_bytes(2, 3))
        self.assert_wrong(self.node.check_move(self.target), self.broken('%s: record 3 does not name this database'
                          % stem), complete=1, broken=1)

    def test_a_record_at_or_below_published_is_not_read_at_the_start(self):
        stem = self.left_behind(records=(2, 3, 4), numbers=(1, 4, 2, 0, 0))
        self.node.write(stem + '-2.commit', b'left over, not whole')
        self.assert_right(self.node.check_move(self.target), complete=1, nothing_found=1)

    def test_a_settled_stream_with_a_record_that_the_node_does_not_accept(self):
        # Settled at 6 because the namespace is gone; the last commit handed out is 4: the only
        # record that may lie above 4 is the settled one, and it must be 5.
        stem = self.left_behind(records=(6,), numbers=(1, 4, 4, 6, 2))
        self.assert_wrong(self.node.check_move(self.target), self.broken('%s: record 6 lies above commit 4 and is '
                          'not the one record that a stream settled at 6 may keep there (a node says at its start: '
                          'incomplete terminal admission)\n' % stem), complete=1, broken=1)

    def test_a_settled_stream_whose_record_is_right_after_the_last_commit_but_not_the_settled_one(self):
        # Record 5 with the settlement at 6: the node wants the record to be both.
        stem = self.left_behind(records=(5,), numbers=(1, 4, 4, 6, 2))
        self.assert_wrong(self.node.check_move(self.target), self.broken('%s: record 5 lies above commit 4 and is '
                          'not the one record that a stream settled at 6 may keep there (a node says at its start: '
                          'incomplete terminal admission)\n' % stem), complete=1, broken=1)

    def test_a_settled_stream_without_a_record_above_the_last_commit_is_no_finding(self):
        self.left_behind(records=(3, 4), numbers=(1, 4, 4, 6, 2))
        self.assert_right(self.node.check_move(self.target), complete=1, nothing_found=1)

    def test_a_settled_stream_with_the_one_record_that_it_may_keep(self):
        self.left_behind(records=(5,), numbers=(1, 4, 4, 5, 2))
        self.assert_right(self.node.check_move(self.target), complete=1, nothing_found=1)

    def test_a_settled_stream_with_that_record_cut_short(self):
        stem = self.left_behind(records=(5,), numbers=(1, 4, 4, 5, 2))
        self.node.write(stem + '-5.commit', record_bytes(2, 5, object_id=self.OTHER)[:-1])
        self.assert_wrong(self.node.check_move(self.target), self.broken('%s: record 5 is ' % stem), complete=1,
                          broken=1)

    def test_a_settled_stream_with_a_record_beyond_its_settlement(self):
        stem = self.left_behind(records=(5, 6), numbers=(1, 4, 4, 5, 4))
        self.assert_wrong(self.node.check_move(self.target), self.broken('%s: record 6 lies beyond the settlement '
                          'of the stream at 5\n' % stem), complete=1, broken=1)

    def test_names_in_owner_records_that_the_node_reads_and_does_not_accept(self):
        stem = self.left_behind()
        strays = ['stray.commit', stem + '.extra.recovery', stem + '-007.commit', 'do-short-1.commit',
                  stem + '-0.commit', stem + '-18446744073709551616.commit']
        for name in strays:
            self.node.write(name, b'x')
        result = self.node.check_move(self.target)
        self.assert_wrong(result, *[self.broken('it does not accept the name %s\n' % name) for name in strays],
                          complete=1, nothing_found=1, broken=6)

    def test_the_largest_number_of_64_bits_is_a_record_and_the_next_one_is_not(self):
        stem = self.left_behind(records=(), numbers=(1, 0, 0, 0, 0))
        self.node.record(2, 2 ** 64 - 1, object_id=self.OTHER)
        result = self.node.check_move(self.target)
        self.assertNotIn('does not accept the name', result.out)
        self.assertIn(self.broken('%s: ' % stem), result.out)

    def test_names_that_the_node_does_not_read_at_its_start_are_no_finding(self):
        stem = self.left_behind()
        for name in ('notes.txt', stem + '.ranges', '.kj-tmp.123.4'):
            self.node.write(name, b'x')
        self.assert_right(self.node.check_move(self.target), complete=1, nothing_found=1)

    # ---- nothing else in the target

    def test_a_file_in_the_target_that_is_not_a_file_of_a_stream(self):
        self.measured_case()
        self.node.move(self.target, self.journal, *self.commits)
        open(os.path.join(self.target, 'notes.txt'), 'w').close()
        self.assert_wrong(self.node.check_move(self.target),
                          'NOT A FILE OF A STREAM: notes.txt in %s: %s\n' % (self.target, ASK), complete=1, foreign=1)

    def test_a_holder_file_in_the_target(self):
        self.measured_case()
        self.node.terms(4)
        self.node.holder(4)
        self.node.move(self.target, self.journal, *self.commits, 'do-%s-shards-%d-terms-00000004.holder'
                       % (NAMESPACE, SHARD))
        self.assert_wrong(self.node.check_move(self.target), 'NOT A FILE OF A STREAM: do-%s-shards-%d-terms-'
                          '00000004.holder' % (NAMESPACE, SHARD), complete=1, foreign=1)

    def test_a_directory_in_the_target_with_the_name_of_a_record(self):
        self.measured_case()
        self.node.move(self.target, self.journal, self.commits[0], self.commits[1], self.commits[2])
        os.remove(os.path.join(self.node.records, self.commits[3]))
        os.mkdir(os.path.join(self.target, self.commits[3]))
        result = self.node.check_move(self.target)
        self.assertEqual(result.status, 1)
        self.assertIn('NOT A FILE OF A STREAM: %s in' % self.commits[3], result.out)
        self.assertNotIn('the move is complete and right', result.out)

    # ---- not usable

    def test_an_empty_target_is_not_usable(self):
        self.measured_case()
        self.assert_unusable(self.node.check_move(self.target), 'is empty: nothing was moved to it')

    def test_after_everything_was_put_back_the_target_is_empty_and_the_check_says_so(self):
        self.measured_case()
        self.node.move(self.target, self.journal, *self.commits)
        self.assert_right(self.node.check_move(self.target), complete=1)
        for name in os.listdir(self.target):
            os.rename(os.path.join(self.target, name), os.path.join(self.node.records, name))
        self.assert_unusable(self.node.check_move(self.target), 'is empty: nothing was moved to it')
        self.assert_covered(self.node.run())

    def test_a_target_that_does_not_exist_is_not_usable(self):
        self.measured_case()
        self.assert_unusable(self.node.check_move(self.target + ' not'), 'is not an existing directory')

    def test_a_target_inside_the_data_directory_is_not_usable(self):
        self.measured_case()
        self.assert_unusable(self.node.check_move(self.node.records), 'is inside the data directory')

    def test_a_target_that_is_the_real_owner_records_behind_a_link_is_not_usable(self):
        self.measured_case()
        real = os.path.join(self.node.directory, 'elsewhere')
        os.rename(self.node.records, real)
        os.symlink(real, self.node.records)
        self.assert_unusable(self.node.check_move(real), 'is inside the data directory')

    def test_a_data_directory_without_owner_records_is_not_usable(self):
        self.measured_bucket()
        open(os.path.join(self.target, 'x'), 'w').close()
        os.rmdir(self.node.records)
        self.assert_unusable(self.node.check_move(self.target), 'no directory')

    def test_the_check_needs_the_two_listings_and_takes_no_other_option(self):
        self.measured_case()
        self.node.move(self.target, self.journal, *self.commits)
        self.assert_right(self.node.check_move(self.target), complete=1)
        without = subprocess.run([sys.executable, '-I', SCRIPT, self.node.data, '--moved', self.target],
                                 capture_output=True, text=True)
        self.assertEqual((without.returncode, without.stdout), (2, ''))
        self.assertIn('two listings are needed', without.stderr)
        for more in (['--files'], ['--mv', self.target]):
            result = self.node.check_move(self.target, *more)
            self.assertEqual((result.status, result.out), (2, ''), more)
            self.assertIn('--moved goes with the data directory and the two listings', result.err)

    def test_listings_that_do_not_show_what_the_node_saw_give_no_result(self):
        self.measured_case()
        self.node.stream(2, (1, 9, 9, 0, 0), (), object_id=self.OTHER)
        self.node.terms(2, shard=self.OTHER_SHARD)
        self.node.move(self.target, self.journal, *self.commits)
        self.assert_unusable(self.node.check_move(self.target), NOT_SEEN)

    def test_a_stream_in_the_target_is_a_witness_of_the_listings_too(self):
        self.measured_case()
        self.node.move(self.target, self.journal, *self.commits)
        self.node.keys = [key for key in self.node.keys if '/terms/00000002' not in key]
        self.assert_unusable(self.node.check_move(self.target), 'the term record of term 2 of shard %d is not listed'
                             % SHARD)


class UnusableCalls(Case):
    def test_an_option_may_stand_before_between_or_after_the_two_paths(self):
        self.measured_case()
        first, second = self.node.listing_paths()
        expected = self.node.run('--files').out
        self.assertEqual(len(expected.splitlines()), 5)
        for order in ([self.node.data, '--files', first, second], [self.node.data, first, '--files', second],
                      [self.node.data, first, second, '--files']):
            process = subprocess.run([sys.executable, '-I', SCRIPT] + order, capture_output=True, text=True)
            self.assertEqual((process.returncode, process.stdout), (0, expected), order)

    def test_the_data_directory_alone_is_not_enough(self):
        process = subprocess.run([sys.executable, '-I', SCRIPT, self.node.data], capture_output=True, text=True)
        self.assertEqual((process.returncode, process.stdout), (2, ''))
        self.assertIn('two listings are needed', process.stderr)

    def test_the_help_says_where_the_script_must_not_be_used(self):
        process = subprocess.run([sys.executable, '-I', SCRIPT, '--help'], capture_output=True, text=True)
        text = ' '.join(process.stdout.split())
        self.assertEqual(process.returncode, 0)
        self.assertIn('Do not use it on a cluster where a 0.7.2 node ran after the first merge or snapshot of a '
                      '0.7.3 node.', text)
        self.assertIn('Do not use it when files of the bucket were removed by hand or by a lifecycle rule.', text)
        self.assertIn('Rely on the check with --moved.', text)
        self.assertIn('names most streams that were moved in part, not all', text)
        self.assertIn('It says "the move is complete and right" only if all of this holds', text)
        self.assertIn('it never says that the node will start, only that nothing was found that would stop it', text)
        self.assertIn('The list that you kept is the only record of it', text)
        self.assertIn('it does not show that everything that was to move arrived in DIR: compare DIR with the list '
                      'also when the count is right', text)
        self.assertIn('A node with a stream moved only in part can stop when it starts', text)
        self.assertIn('A copy of the first listing is no second listing', text)
        self.assertIn('sudo python3 stale-owner-records.py /var/lib/coworkerd listing-1.txt listing-2.txt --moved DIR',
                      text)

    def test_the_help_begins_with_the_whole_procedure_in_its_order(self):
        process = subprocess.run([sys.executable, '-I', SCRIPT, '--help'], capture_output=True, text=True)
        text = process.stdout
        steps = [' 1. Take two listings of the bucket',
                 'aws s3 ls --recursive --summarize "s3://BUCKET/PREFIX/do/" > listing-2.txt && echo taken',
                 ' 2. See what the script says',
                 'sudo python3 stale-owner-records.py /var/lib/coworkerd listing-1.txt listing-2.txt\n',
                 ' 3. Make a new, empty directory DIR outside the data directory',
                 'listing-1.txt listing-2.txt --mv DIR > moves.txt',
                 ' 4. Read moves.txt, then run it',
                 'sudo sh -e moves.txt',
                 ' 5. Check the move',
                 'listing-1.txt listing-2.txt --moved DIR --left N:M:D',
                 ' 6. Start the node only if step 5 ended with "the move is complete and right".',
                 'AFTERWARDS KEEP DIR AND moves.txt. Do not delete them',
                 'a later release will say when they are no longer needed',
                 'To put everything back: stop',
                 'Take both listings AFTER the node has stopped']
        places = [text.find(step) for step in steps]
        self.assertNotIn(-1, places, [step for step, place in zip(steps, places) if place < 0])
        self.assertEqual(places, sorted(places))

    def test_the_help_says_what_the_script_checks_of_a_listing_and_what_it_cannot_see(self):
        process = subprocess.run([sys.executable, '-I', SCRIPT, '--help'], capture_output=True, text=True)
        text = ' '.join(process.stdout.split())
        for sentence in ('Log files that begin above L are not compared',
                         'Take both listings AFTER the node has stopped, the second after the first has ended',
                         'use a listing only if its command ended with success',
                         "Take BUCKET and PREFIX from the node's own configuration.",
                         'it holds for a bucket whose files are intact.',
                         'a listing of an older copy of the same bucket under the same key names, which cannot be '
                         'told from the real one',
                         'aws s3 ls --recursive --summarize "s3://BUCKET/PREFIX/do/" > listing-1.txt && echo taken',
                         'With --summarize a listing ends with two lines, "Total Objects: N" and "Total Size: M"',
                         'it shows what this node itself saw in the bucket',
                         'stops with "no owner journal for this term" if it finds none.',
                         'If DIR is on another file system, every move is a copy and a delete',
                         'it is tested with Python 3.9 and 3.12 and uses nothing newer than 3.8 by the documentation',
                         'Such a stream catches removed files only where no other listed file covers the same '
                         'commits.',
                         'files of a stream that were taken to any other place are not seen',
                         'on some systems (macOS) it skips an existing target without an error, which cannot '
                         'happen in an empty directory'):
            self.assertIn(sentence, text)
        self.assertIn(DO_NOT_MOVE, text)

    def test_no_arguments(self):
        process = subprocess.run([sys.executable, '-I', SCRIPT], capture_output=True, text=True)
        self.assertEqual((process.returncode, process.stdout), (2, ''))

    def test_a_directory_without_owner_records(self):
        os.rmdir(self.node.records)
        self.assert_unusable(self.node.run(), 'no directory')

    def test_a_listing_that_does_not_exist(self):
        self.measured_case()
        self.node.run()
        missing = os.path.join(self.node.directory, 'none')
        command = [sys.executable, '-I', SCRIPT, self.node.data, self.node.listing_paths()[0], missing]
        process = subprocess.run(command, capture_output=True, text=True)
        self.assertEqual((process.returncode, process.stdout), (2, ''))
        self.assertIn('cannot read the listing', process.stderr)

    def call_with_listings(self, *paths):
        self.measured_case()
        self.assert_covered(self.node.run())
        command = [sys.executable, '-I', SCRIPT, self.node.data, *paths]
        return Result(subprocess.run(command, capture_output=True, text=True))

    def test_one_listing_is_not_enough(self):
        first = self.node.listing_paths()[0]
        self.assert_unusable(self.call_with_listings(first), 'two listings are needed, the second taken after the '
                             'first has ended (1 given)')

    def test_three_listings_are_refused(self):
        first, second = self.node.listing_paths()
        self.assert_unusable(self.call_with_listings(first, second, first), 'two listings are needed')

    def test_the_same_file_given_twice_is_not_two_listings(self):
        first = self.node.listing_paths()[0]
        self.assert_unusable(self.call_with_listings(first, first), 'the two listings are one and the same file')

    def test_a_second_name_of_the_same_file_is_not_a_second_listing(self):
        self.measured_case()
        self.node.run()
        first = self.node.listing_paths()[0]
        for number, make in enumerate((os.link, os.symlink)):
            other = os.path.join(self.node.directory, 'other-name-%d.txt' % number)
            make(first, other)
            command = [sys.executable, '-I', SCRIPT, self.node.data, first, other]
            result = Result(subprocess.run(command, capture_output=True, text=True))
            self.assert_unusable(result, 'the two listings are one and the same file')


class WhatTheNodeItselfSaw(Case):
    """Every stream of the node, also one with nothing open, says what a listing must show."""

    OTHER = 'd' * 64
    OTHER_SHARD = int(OTHER[:16], 16) % 1024

    def quiet_stream(self, term=2, published=9, **where):
        self.node.stream(term, (1, published, published, 0, 0), (), object_id=self.OTHER, **where)

    def other_bucket(self, *names):
        self.node.bucket(*names, object_id=self.OTHER)

    def assert_goes_on(self, result):
        self.assert_covered(result)
        self.assertIn('1 streams with nothing open, 0 settled, 1 COVERED, 0 DO NOT TOUCH', result.out)

    def test_a_quiet_stream_whose_published_commits_are_nowhere_in_the_listing(self):
        self.measured_case()
        self.quiet_stream()
        self.node.terms(2, shard=self.OTHER_SHARD)
        self.assert_unusable(self.node.run(), '%s (stream %s: this node saw the commits 1 to 9 of its database in '
                             'the bucket, the listing has files for 1 to 0 only): it is older, of another bucket, '
                             'or files were removed, or the bucket changed while the listing was taken: take both '
                             'listings again; if the same line comes twice, ask in the issues of the project '
                             '(github.com/coworkerd/coworkerd/issues); no verdict'
                             % (NOT_SEEN, stem_of(2, object_id=self.OTHER)))

    def test_a_listing_taken_while_merged_files_were_merged_again_says_to_take_both_again(self):
        # The first input was seen, the new file not yet, the second input was already gone.
        self.measured_case()
        self.quiet_stream(term=4, published=100)
        self.other_bucket(cut(1, 4, 0), log(1, 1, 50, 4))
        self.node.terms(4, shard=self.OTHER_SHARD)
        self.assert_unusable(self.node.run(), 'the listing has files for 1 to 50 only): it is older, of another '
                             'bucket, or files were removed, or the bucket changed while the listing was taken: '
                             'take both listings again')

    def test_a_quiet_stream_of_a_term_that_the_listing_does_not_know(self):
        self.measured_case()
        self.quiet_stream(term=7)
        self.other_bucket(cut(1, 1, 0), log(1, 1, 9, 7))
        self.node.terms(1, 2, 3, shard=self.OTHER_SHARD)
        self.assert_unusable(self.node.run(), '%s (stream %s: the term record of term 7 of shard %d is not listed)'
                             % (NOT_SEEN, stem_of(7, object_id=self.OTHER), self.OTHER_SHARD))

    def test_a_quiet_stream_that_the_listing_shows_lets_the_run_go_on(self):
        self.measured_case()
        self.quiet_stream()
        self.other_bucket(cut(1, 1, 0), log(0, 1, 5, 1), log(0, 6, 9, 2))
        self.node.terms(2, shard=self.OTHER_SHARD)
        self.assert_goes_on(self.node.run())

    def test_files_that_end_before_what_the_stream_saw(self):
        self.measured_case()
        self.quiet_stream()
        self.other_bucket(cut(1, 1, 0), log(0, 1, 5, 1), log(0, 7, 9, 2))
        self.node.terms(2, shard=self.OTHER_SHARD)
        self.assert_unusable(self.node.run(), 'the listing has files for 1 to 5 only')

    def test_a_snapshot_that_replaced_the_files_shows_them(self):
        self.measured_case()
        self.quiet_stream()
        self.other_bucket(cut(1, 1, 0), snapshot(30, 5), cut(20, 5, 1))
        self.node.terms(2, shard=self.OTHER_SHARD)
        self.assert_goes_on(self.node.run())

    def test_any_listed_file_shows_them_also_one_behind_a_late_cut_outside_the_chain(self):
        # A reader ignores the late cut of term 3; the stricter count for COVERED would not.
        self.measured_case()
        self.quiet_stream(published=4)
        self.other_bucket(cut(1, 2, 0), cut(3, 3, 2), cut(5, 4, 2), log(0, 1, 4, 2))
        self.node.terms(2, 3, 4, shard=self.OTHER_SHARD)
        self.assert_goes_on(self.node.run())

    def test_commits_that_a_later_cut_cut_off_may_be_gone_but_not_those_before_it(self):
        self.measured_case()
        self.quiet_stream(published=4)
        self.other_bucket(cut(1, 2, 0), log(0, 1, 2, 2), cut(3, 3, 2))
        self.node.terms(2, 3, shard=self.OTHER_SHARD)
        self.assert_goes_on(self.node.run())
        self.node.keys.remove('some/prefix/do/%s/objects/%s/00000000/%s' % (NAMESPACE, self.OTHER, log(0, 1, 2, 2)))
        self.assert_unusable(self.node.run(), 'this node saw the commits 1 to 2 of its database')

    def test_a_database_with_a_deletion_mark_is_no_witness(self):
        self.measured_case()
        self.quiet_stream(database=3)
        self.node.keys.append('some/prefix/do/%s/objects/%s/facets/00000003.deleted' % (NAMESPACE, self.OTHER))
        self.assert_goes_on(self.node.run())

    def test_a_stream_that_the_node_settled_because_the_namespace_is_gone_is_no_witness(self):
        self.measured_case()
        self.node.stream(2, (1, 9, 9, 9, 2), (), object_id=self.OTHER)
        result = self.node.run()
        self.assert_covered(result)
        self.assertIn('0 streams with nothing open, 1 settled, 1 COVERED, 0 DO NOT TOUCH', result.out)

    def test_a_superseded_stream_is_a_witness_of_what_it_saw_published(self):
        self.measured_case()
        self.node.stream(2, (1, 9, 8, 9, 4), (), object_id=self.OTHER)
        self.other_bucket(cut(1, 1, 0), log(0, 1, 7, 2))
        self.node.terms(2, shard=self.OTHER_SHARD)
        self.assert_unusable(self.node.run(), 'this node saw the commits 1 to 8 of its database in the bucket, the '
                             'listing has files for 1 to 7 only')

    def test_a_namespace_that_the_listing_does_not_have_is_no_witness(self):
        self.measured_case()
        self.quiet_stream(namespace='e' * 64)
        self.assert_goes_on(self.node.run())

    def test_a_listing_with_no_namespace_of_this_node_is_refused(self):
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), log(1, 1, 4, 3), namespace='e' * 64)
        self.node.terms(2, 3, namespace='e' * 64)
        self.assert_unusable(self.node.run(), NOT_SEEN + ' (it has no key of any namespace that this node has '
                             'streams of)')

    def test_the_listing_that_fails_is_named(self):
        self.measured_case()
        without = self.node.listing_text()
        self.quiet_stream()
        self.other_bucket(cut(1, 1, 0), log(0, 1, 9, 2))
        self.node.terms(2, shard=self.OTHER_SHARD)
        complete = self.node.listing_text()
        self.assert_unusable(self.node.run(listing=complete, second=without), 'listing-2.txt: ' + NOT_SEEN)
        self.assert_unusable(self.node.run(listing=without, second=complete), 'listing-1.txt: ' + NOT_SEEN)


class NamesThatAreNoText(Case):
    """A name with a byte that is no UTF-8 is printed with an escape, never with a traceback."""

    UTF8 = dict(os.environ, LC_ALL='en_US.UTF-8', LANG='en_US.UTF-8')

    def run_bytes(self, *options):
        """Two streams; the listing has a key with the byte e9 in the second one's database."""
        other = 'c' * 64
        self.measured_case()
        self.node.stream(2, (1, 4, 0, 0, 0), (1, 2, 3, 4), object_id=other)
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), log(1, 1, 4, 3), object_id=other)
        self.node.terms(1, 2, 3, shard=int(other[:16], 16) % 1024)
        line = b'2026-12-23 05:53:31        464 some/prefix/do/%s/objects/%s/00000000/caf\xe9.txt\n' % (
            NAMESPACE.encode(), other.encode())
        lines = self.node.object_lines().encode() + line
        sizes = [int(each.split()[2]) for each in lines.splitlines()]
        text = lines + b'\nTotal Objects: %d\n   Total Size: %d\n' % (len(sizes), sum(sizes))
        for path in self.node.listing_paths():
            with open(path, 'wb') as file:
                file.write(text)
        command = [sys.executable, '-I', SCRIPT, *options, self.node.data, *self.node.listing_paths()]
        return subprocess.run(command, capture_output=True, env=self.UTF8)

    def test_a_key_with_such_a_byte_in_the_report(self):
        process = self.run_bytes()
        self.assertEqual(process.returncode, 1, process.stderr)
        self.assertEqual(process.stderr, b'')
        self.assertIn(b'unknown files in the bucket (caf\\udce9.txt): ' + ASK.encode(), process.stdout)
        self.assertIn(b'1 COVERED, 1 DO NOT TOUCH', process.stdout)

    def test_a_key_with_such_a_byte_with_files(self):
        process = self.run_bytes('--files')
        self.assertEqual(process.returncode, 1, process.stderr)
        self.assertEqual(len(process.stdout.splitlines()), 5)
        self.assertNotIn(b'Traceback', process.stderr)

    def test_a_file_name_with_such_a_byte_in_owner_records(self):
        self.measured_case()
        self.assert_covered(self.node.run())
        name = os.fsencode(self.node.records) + b'/caf\xe9.recovery'
        try:
            open(name, 'wb').close()
        except OSError:
            self.skipTest('this file system takes no file name that is not UTF-8')
        process = subprocess.run([sys.executable, '-I', SCRIPT, self.node.data, *self.node.listing_paths()],
                                 capture_output=True, env=self.UTF8)
        self.assertEqual(process.returncode, 1, process.stderr)
        self.assertIn(b'name not understood', process.stdout)
        self.assertIn(b'1 COVERED, 1 DO NOT TOUCH', process.stdout)
        self.assertNotIn(b'Traceback', process.stderr)


@unittest.skipIf(AS_ROOT, 'root may read every file')
class FilesThatThisUserMayNotRead(Case):
    """A file that the caller may not read says nothing about the node: the run ends with status
    2 and one sentence, in both modes, and prints no verdict."""

    OTHER = 'c' * 64

    def setUp(self):
        super().setUp()
        self.target = os.path.join(self.node.directory, 'moved aside')
        os.mkdir(self.target)
        self.measured_case()
        # A stream that stays: nothing open, and what it saw is in the listings.
        self.node.stream(4, (1, 9, 9, 0, 0), (), object_id=self.OTHER)
        self.node.bucket(log(1, 1, 9, 4), object_id=self.OTHER)
        self.node.terms(4, shard=int(self.OTHER[:16], 16) % 1024)
        self.stays = os.path.join(self.node.records, stem_of(4, object_id=self.OTHER) + '.recovery')
        self.moves = [stem_of(2) + '.recovery'] + ['%s-%d.commit' % (stem_of(2), number) for number in (1, 2, 3, 4)]

    def lock(self, path):
        mode = os.stat(path).st_mode
        os.chmod(path, 0)
        self.addCleanup(os.chmod, path, mode)

    def assert_no_permission(self, result, path):
        self.assertEqual((result.status, result.out), (2, ''), result.err)
        self.assertEqual(result.err, "cannot read %s: run this as a user that can read the node's files (the "
                         'examples use sudo)\n' % path)

    def test_the_check_of_a_move_with_a_recovery_file_that_stays_and_may_not_be_read(self):
        # The node would start: only this caller cannot read the file.
        self.node.move(self.target, *self.moves)
        self.assertEqual(self.node.check_move(self.target).status, 0)
        self.lock(self.stays)
        self.assert_no_permission(self.node.check_move(self.target), self.stays)

    def test_the_main_mode_with_a_recovery_file_that_may_not_be_read(self):
        self.lock(self.stays)
        self.assert_no_permission(self.node.run(), self.stays)
        self.assert_no_permission(self.node.run('--files'), self.stays)

    def test_the_main_mode_with_a_record_that_may_not_be_read(self):
        record = os.path.join(self.node.records, self.moves[2])
        self.lock(record)
        self.assert_no_permission(self.node.run(), record)

    def test_the_check_of_a_move_with_a_record_in_the_target_that_may_not_be_read(self):
        self.node.move(self.target, *self.moves)
        record = os.path.join(self.target, self.moves[2])
        self.lock(record)
        self.assert_no_permission(self.node.check_move(self.target), record)

    def test_owner_records_that_may_not_be_read(self):
        self.lock(self.node.records)
        self.assert_no_permission(self.node.run(), self.node.records)
        self.assert_no_permission(self.node.check_move(self.target), self.node.records)

    def test_a_data_directory_that_may_not_be_entered(self):
        self.lock(self.node.data)
        self.assert_no_permission(self.node.run(), self.node.records)

    def test_a_target_that_may_not_be_read(self):
        self.node.move(self.target, *self.moves)
        self.lock(self.target)
        self.assert_no_permission(self.node.check_move(self.target), self.target)
        self.assert_no_permission(self.node.run('--mv', self.target), self.target)

    def test_a_listing_that_may_not_be_read(self):
        self.node.run()
        second = self.node.listing_paths()[1]
        self.lock(second)
        command = [sys.executable, '-I', SCRIPT, self.node.data, *self.node.listing_paths()]
        self.assert_no_permission(Result(subprocess.run(command, capture_output=True, text=True)), second)

    def test_a_holder_file_that_may_not_be_read(self):
        self.node.terms(7)
        self.node.holder(7)
        holder = os.path.join(self.node.records, 'do-%s-shards-%d-terms-00000007.holder' % (NAMESPACE, SHARD))
        self.lock(holder)
        self.assert_no_permission(self.node.run(), holder)


class AnErrorOfTheScript(Case):
    """Whatever goes wrong inside the script ends as status 2 and one line, with no verdict."""

    def test_a_python_older_than_3_8_gets_one_plain_sentence(self):
        self.measured_case()
        self.node.run()
        module = load_script()
        with unittest.mock.patch.object(module.sys, 'version_info', (3, 7, 17, 'final', 0)):
            status, out, err = run_in_process(module, [self.node.data, *self.node.listing_paths()])
        self.assertEqual((status, out), (2, ''))
        self.assertEqual(err, 'this script needs Python 3.8 or later; this is Python 3.7\n')

    def test_an_unexpected_error_prints_no_verdict_and_ends_with_status_2(self):
        self.measured_case()
        self.assert_covered(self.node.run())
        module = load_script()
        arguments = [self.node.data, *self.node.listing_paths()]
        with unittest.mock.patch.object(module, 'judge', side_effect=RuntimeError('made up')):
            status, out, err = run_in_process(module, arguments)
        self.assertEqual((status, out), (2, ''))
        self.assertEqual(err, 'internal error: RuntimeError: made up; no verdict of this run may be used\n')

    def test_an_error_while_the_result_is_printed_ends_with_status_2(self):
        self.measured_case()
        self.node.run()
        module = load_script()
        with unittest.mock.patch.object(module, 'write_lines', side_effect=BrokenPipeError('made up')):
            status, out, err = run_in_process(module, [self.node.data, *self.node.listing_paths()])
        self.assertEqual((status, out), (2, ''))
        self.assertIn('internal error: BrokenPipeError', err)

    def test_the_same_run_without_the_error(self):
        self.measured_case()
        self.node.run()
        status, out, err = run_in_process(load_script(), [self.node.data, *self.node.listing_paths()])
        self.assertEqual((status, err), (0, ''))
        self.assertIn('1 COVERED, 0 DO NOT TOUCH', out)


class TermRecordsThatAreKept(Case):
    def test_only_the_term_records_of_shards_that_a_stream_or_holder_names_are_kept(self):
        self.measured_case()
        self.node.holder(1, state=b'0', shard=7)
        self.node.terms(1, shard=7)
        for shard in range(100, 140):
            self.node.terms(1, 2, 3, shard=shard, namespace='f' * 64)
        self.assert_covered(self.node.run())
        module = load_script()
        wanted = module.Wanted({module.Database(NAMESPACE, OBJECT, 0)}, {(NAMESPACE, SHARD), (NAMESPACE, 7)})
        listing = module.read_listing(self.node.listing_paths()[0], wanted)
        self.assertEqual(listing.term_record_count, 124)
        self.assertEqual({key[1] for key in listing.term_records}, {SHARD, 7})
        self.assertEqual(len(listing.term_records), 4)


class FilesOfCoworkerd070And071(Case):
    """0.7.0 and 0.7.1 wrote another layout: a generation before every term, and a shard's terms
    under "epochs/". The script does not read it, and neither does coworkerd 0.7.2 or later: the
    run ends with status 2 and one sentence, wherever the old layout shows."""

    VERSIONS = ('0.7.0', '0.7.1')
    REFUSAL = ('This script reads the layout of 0.7.2 and later only, and coworkerd 0.7.2 and later do not read '
               'these files either. Move nothing.\n')

    def setUp(self):
        super().setUp()
        self.target = os.path.join(self.node.directory, 'moved aside')
        os.mkdir(self.target)

    def old_stem(self, term, database=0):
        return 'do-%s-objects-%s-%08x-1-%d' % (NAMESPACE, OBJECT, database, term)

    def old_record(self, term, number):
        """The header of 209 bytes: a generation of four bytes stands before the term."""
        frames = b'made-up frames'
        header = b'COWOWN01' + NAMESPACE.encode() + OBJECT.encode()
        header += struct.pack('<IIIQQ', 0, SHARD, 1, term, number) + b'\0' * 37 + struct.pack('<Q', len(frames))
        return header + frames + b'\0' * 32

    def old_owner_records(self, version, directory=None):
        """What a node of that version leaves: a quiet stream, an open one, a holder file."""
        write = self.node.write if directory is None else (
            lambda name, content: open(os.path.join(directory, name), 'wb').write(content))
        write(self.old_stem(1) + '.recovery', (self.old_stem(1) + '.recovery\n1\n0\n0\n0\n0\n').encode())
        write(self.old_stem(2) + '.recovery', (self.old_stem(2) + '.recovery\n1\n4\n0\n0\n0\n').encode())
        for number in (1, 2, 3, 4):
            write('%s-%d.commit' % (self.old_stem(2), number), self.old_record(2, number))
        write('do-%s-shards-%d-epochs-%016x.holder' % (NAMESPACE, SHARD, 1), b'1{"made":"up"}')
        if version == '0.7.1':
            # 0.7.1 knows the settlement "superseded" and the index of published ranges.
            superseded = self.old_stem(1, database=1)
            write(superseded + '.recovery', (superseded + '.recovery\n1\n4\n3\n4\n4\n').encode())
            write(self.old_stem(2) + '.ranges', b'made up')

    def old_listing(self, files=True, terms=True):
        """A listing of a bucket of format 1, as `aws s3 ls --recursive --summarize` writes it."""
        term = lambda number: '%08x-%016x' % (1, number)
        shard = 'some/prefix/do/%s/shards/%d/' % (NAMESPACE, SHARD)
        database = 'some/prefix/do/%s/objects/%s/00000000/' % (NAMESPACE, OBJECT)
        keys = []
        if files:
            keys += [database + 'cut-%016x-%s-%08x-%016x' % (1, term(1), 0, 0),
                     database + 'cut-%016x-%s-%s' % (5, term(3), term(1)),
                     database + 'log1-%016x-%016x-%s.ltx' % (1, 4, term(3)),
                     database + 'snapshot-%016x-%s.ltx' % (4, term(3))]
        if terms:
            for number in (1, 2, 3):
                keys += [shard + 'epochs/%016x' % number, shard + 'epochs/%016x.start' % number]
            keys += [shard + 'epochs/%016x.released' % 1, shard + 'owner']
        return summarized(''.join('2026-12-23 05:53:31 %10d %s\n' % (464, key) for key in sorted(keys)))

    def assert_old_layout(self, result, seen):
        self.assertEqual((result.status, result.out), (2, ''), result.err)
        self.assertIn('these files were written by coworkerd 0.7.0 or 0.7.1 (%s). ' % seen, result.err)
        self.assertTrue(result.err.endswith(self.REFUSAL), result.err)
        self.assertEqual(result.err.count('\n'), 1)

    def first_old_name(self):
        return '%s.recovery in %s' % (self.old_stem(1), self.node.records)

    def test_a_data_directory_and_listings_of_the_old_layout(self):
        for version in self.VERSIONS:
            with self.subTest(version=version):
                self.old_owner_records(version)
                old = self.old_listing()
                self.assert_old_layout(self.node.run(listing=old), self.first_old_name())
                self.assert_old_layout(self.node.run('--files', listing=old), self.first_old_name())
                self.assert_old_layout(self.node.run('--mv', self.target, listing=old), self.first_old_name())

    def test_a_data_directory_of_the_old_layout_with_listings_of_the_new_one(self):
        for version in self.VERSIONS:
            with self.subTest(version=version):
                self.old_owner_records(version)
                self.measured_bucket()
                self.assert_old_layout(self.node.run(), self.first_old_name())

    def test_listings_of_the_old_layout_with_a_data_directory_of_the_new_one(self):
        self.measured_case()
        new = self.node.listing_text()
        old = self.old_listing()
        key = 'some/prefix/do/%s/objects/%s/00000000/cut-%016x-%08x-%016x-%08x-%016x' % (
            NAMESPACE, OBJECT, 1, 1, 1, 0, 0)
        for first, second, path in ((old, old, 'listing-1.txt'), (old, new, 'listing-1.txt'),
                                    (new, old, 'listing-2.txt')):
            result = self.node.run(listing=first, second=second)
            self.assert_old_layout(result, key + ' in the listing')
            self.assertTrue(result.err.startswith(os.path.join(self.node.directory, path) + ': these files'))

    def test_a_listing_with_terms_of_the_old_layout_only(self):
        self.measured_case()
        key = 'some/prefix/do/%s/shards/%d/epochs/%016x' % (NAMESPACE, SHARD, 1)
        old = summarized(self.node.object_lines() + self.old_listing(files=False).split('\n\n')[0] + '\n')
        self.assert_old_layout(self.node.run(listing=old), key + ' in the listing')

    def test_a_listing_with_one_file_of_the_old_layout_among_new_ones(self):
        # A prefix that was used again: when in doubt the old layout decides.
        self.measured_case()
        for name in ('log0-%016x-%016x-%08x-%016x.ltx' % (5, 5, 1, 3), 'snapshot-%016x-%08x-%016x.ltx' % (4, 1, 3),
                     'cut-%016x-%08x-%016x-%08x-%016x' % (5, 1, 3, 1, 1)):
            key = 'some/prefix/do/%s/objects/%s/00000007/%s' % (NAMESPACE, 'f' * 64, name)
            old = summarized(self.node.object_lines() + '2026-12-23 05:53:31        464 %s\n' % key)
            self.assert_old_layout(self.node.run(listing=old), key + ' in the listing')

    def test_one_holder_file_of_the_old_layout_among_new_names(self):
        self.measured_case()
        name = 'do-%s-shards-%d-epochs-%016x.holder' % (NAMESPACE, SHARD, 1)
        self.node.write(name, b'1{"made":"up"}')
        self.assert_old_layout(self.node.run(), '%s in %s' % (name, self.node.records))

    def test_the_check_of_a_move_refuses_the_old_layout_in_owner_records_and_in_the_target(self):
        for version in self.VERSIONS:
            with self.subTest(version=version):
                self.old_owner_records(version)
                self.measured_bucket()
                open(os.path.join(self.target, 'something'), 'w').close()
                self.assert_old_layout(self.node.check_move(self.target), self.first_old_name())
        for name in os.listdir(self.node.records):
            os.rename(os.path.join(self.node.records, name), os.path.join(self.target, name))
        self.assert_old_layout(self.node.check_move(self.target),
                               '%s.recovery in %s' % (self.old_stem(1), self.target))

    def test_the_check_of_a_move_refuses_listings_of_the_old_layout(self):
        self.measured_case()
        self.node.move(self.target, *os.listdir(self.node.records))
        result = self.node.run('--moved', self.target, listing=self.old_listing())
        self.assertEqual((result.status, result.out), (2, ''))
        self.assertIn('these files were written by coworkerd 0.7.0 or 0.7.1 (', result.err)

    def test_names_of_0_7_2_that_come_close_are_not_taken_for_the_old_layout(self):
        # A term whose eight hex digits read like a decimal number, and the "epochs/" that a
        # bucket of 0.7.2 has under "members/".
        term = 0x10000000
        self.node.stream(term, (1, 4, 0, 0, 0), (1, 2, 3, 4))
        self.node.bucket(cut(1, 1, 0), cut(5, term + 1, 1), log(1, 1, 4, term + 1))
        self.node.terms(term, term + 1)
        self.node.keys.append('some/prefix/members/node-1/epochs/0000000001')
        self.node.keys.append('some/prefix/do/%s/shards/%d/alarms/%s/%08x-%016x-%016x'
                              % (NAMESPACE, SHARD, OBJECT, 2, 4, 0))
        result = self.node.run()
        self.assert_covered(result)
        self.assertIn('term %d' % term, result.out)

    def test_the_help_says_for_which_versions_the_script_is(self):
        process = subprocess.run([sys.executable, '-I', SCRIPT, '--help'], capture_output=True, text=True)
        text = ' '.join(process.stdout.split())
        self.assertIn('This script is for nodes of coworkerd 0.7.2 and later. The files of 0.7.0 and 0.7.1 have '
                      'another layout, in owner-records and in the bucket: the script refuses them, and coworkerd '
                      '0.7.2 and later do not read them either.', text)


class TwoListings(Case):
    """Other owners can write while a listing is taken; only a second listing shows it."""

    def changed(self, change):
        """Run with a second listing to which the change was applied; the first is as measured."""
        self.measured_case()
        first = self.node.listing_text()
        change()
        return self.node.run(listing=first, second=self.node.listing_text())

    def key_of(self, name):
        return 'do/%s/objects/%s/00000000/%s' % (NAMESPACE, OBJECT, name)

    def test_the_same_names_and_sizes_twice_give_a_verdict(self):
        self.measured_case()
        self.assert_covered(self.node.run())

    def test_new_small_logs_above_the_last_commit_handed_out_do_not_matter(self):
        # A node that still writes to the database adds a small file every few seconds.
        result = self.changed(lambda: self.node.bucket(log(0, 5, 5, 3), log(0, 6, 6, 3), log(0, 7, 7, 3)))
        self.assert_covered(result)
        self.assertIn('bucket: 1 to 7, oldest later cut at 5 in term 3', result.out)

    def test_small_logs_above_the_last_commit_handed_out_that_are_gone_or_changed_do_not_matter(self):
        self.measured_case()
        second = self.node.listing_text()
        self.node.bucket(log(0, 5, 5, 3), log(0, 6, 6, 3), size=9)
        result = self.node.run(listing=self.node.listing_text(), second=second)
        self.assert_covered(result)
        self.assertIn('bucket: 1 to 4, oldest later cut at 5 in term 3', result.out)

    def test_a_new_later_cut_between_the_listings(self):
        def owner_change():
            self.node.terms('00000003.end', 4)
            self.node.bucket(cut(5, 4, 1))
        result = self.changed(owner_change)
        self.assert_unusable(result, 'the two listings differ in %s: the bucket changed between them, or one of '
                             'them is not complete; %s' % (self.key_of(cut(5, 4, 1)), NEW_LISTINGS))

    def test_a_new_cut_far_above_the_last_commit_handed_out_between_the_listings(self):
        self.assert_unusable(self.changed(lambda: self.node.bucket(cut(900, 3, 1))),
                             'the two listings differ in ' + self.key_of(cut(900, 3, 1)))

    def test_a_new_snapshot_of_a_later_term_between_the_listings(self):
        self.assert_unusable(self.changed(lambda: self.node.bucket(snapshot(900, 3))),
                             'the two listings differ in ' + self.key_of(snapshot(900, 3)))

    def test_a_covering_file_removed_between_the_listings(self):
        def remove():
            self.node.keys.remove('some/prefix/' + self.key_of(log(1, 1, 4, 3)))
        self.assert_unusable(self.changed(remove), 'the two listings differ in ' + self.key_of(log(1, 1, 4, 3)))

    def test_a_merged_file_that_begins_at_or_below_the_last_commit_handed_out_appears(self):
        # An owner merged 1 to 4 with files above: the merged file spans the cut at 5.
        self.assert_unusable(self.changed(lambda: self.node.bucket(log(1, 1, 9, 3))),
                             'the two listings differ in ' + self.key_of(log(1, 1, 9, 3)))

    def test_a_log_that_begins_exactly_at_the_last_commit_handed_out_is_compared(self):
        self.assert_unusable(self.changed(lambda: self.node.bucket(log(0, 4, 4, 3))),
                             'the two listings differ in ' + self.key_of(log(0, 4, 4, 3)))

    def test_a_cut_that_only_the_first_listing_has(self):
        self.measured_case()
        second = self.node.listing_text()
        self.node.bucket(cut(3, 4, 1))
        result = self.node.run(listing=self.node.listing_text(), second=second)
        self.assert_unusable(result, 'the two listings differ in ' + self.key_of(cut(3, 4, 1)))

    def test_an_unknown_name_that_appears_between_the_listings(self):
        self.assert_unusable(self.changed(lambda: self.node.bucket('log2-x')),
                             'the two listings differ in ' + self.key_of('log2-x'))

    def test_a_deletion_request_that_appears_between_the_listings(self):
        key = 'do/%s/objects/%s/facets/00000001.delete-00000003' % (NAMESPACE, OBJECT)
        self.node.stream(2, (1, 4, 0, 0, 0), (1, 2, 3, 4), database=1)
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), log(1, 1, 4, 3), database=1)
        self.node.terms(2, 3)
        first = self.node.listing_text()
        self.node.keys.append('some/prefix/' + key)
        result = self.node.run(listing=first, second=self.node.listing_text())
        self.assert_unusable(result, 'the two listings differ in ' + key)

    def test_the_largest_last_commit_of_two_streams_of_one_database_decides_what_is_compared(self):
        # Term 2 handed out 1 to 4, term 5 handed out 5 to 9: a log that begins at 7 is compared.
        self.measured_stream()
        self.node.stream(5, (1, 9, 4, 0, 0), (5, 6, 7, 8, 9))
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), log(1, 1, 4, 3), cut(5, 5, 1), cut(10, 6, 5), log(0, 5, 9, 6))
        self.node.terms(2, 3, 4, 5, 6)
        first = self.node.listing_text()
        self.assertEqual(self.node.run().out.count(COVERED), 2)
        self.node.bucket(log(0, 7, 7, 6))
        result = self.node.run(listing=first, second=self.node.listing_text())
        self.assert_unusable(result, 'the two listings differ in ' + self.key_of(log(0, 7, 7, 6)))

    def test_a_file_with_another_size_in_the_second_listing(self):
        def grow():
            self.node.sizes[self.node.keys[2]] = 465
        self.assert_unusable(self.changed(grow), 'the two listings differ in ' + self.key_of(log(1, 1, 4, 3)))

    def test_a_new_term_record_of_the_shard_in_the_second_listing(self):
        result = self.changed(lambda: self.node.terms('00000003.end', 4))
        self.assert_unusable(result, 'the two listings differ in do/%s/shards/%d/terms/00000003.end'
                             % (NAMESPACE, SHARD))

    def test_the_first_difference_in_the_order_of_a_listing_is_named(self):
        def more():
            self.node.terms(4)
            self.node.bucket(log(0, 2, 3, 3), cut(9, 3, 1))
        self.assert_unusable(self.changed(more), 'differ in %s:' % self.key_of(cut(9, 3, 1)))

    def test_changes_in_another_database_and_another_shard_do_not_matter(self):
        def elsewhere():
            self.node.bucket(log(0, 1, 1, 1), object_id='e' * 64)
            self.node.terms(1, 2, shard=(SHARD + 1) % 1024)
            self.node.keys.append('some/prefix/do/%s/shards/%d/alarms/%s/00000002-%016x-%016x'
                                  % (NAMESPACE, SHARD, OBJECT, 4, 0))
        self.assert_covered(self.changed(elsewhere))

    def test_a_database_that_is_not_judged_may_change(self):
        # The second stream has nothing open: the bucket is not asked about its database.
        quiet = 'c' * 64
        self.node.stream(1, (1, 2, 2, 0, 0), (), object_id=quiet)
        self.node.bucket(cut(1, 1, 0), log(0, 1, 2, 1), object_id=quiet)
        self.node.terms(1, shard=int(quiet[:16], 16) % 1024)
        result = self.changed(lambda: self.node.bucket(log(0, 3, 3, 1), object_id=quiet))
        self.assertEqual((result.status, result.err), (0, ''))
        self.assertIn('1 streams with nothing open, 0 settled, 1 COVERED, 0 DO NOT TOUCH', result.out)

    def test_two_listings_of_two_prefixes(self):
        self.measured_case()
        first = self.node.listing_text()
        result = self.node.run(listing=first, second=first.replace('some/prefix/', 'another/prefix/'))
        self.assert_unusable(result, 'the two listings are of two prefixes, "some/prefix/do/" and '
                             '"another/prefix/do/"')

    def test_a_second_listing_that_is_cut_off_is_named(self):
        self.measured_case()
        first = self.node.listing_text()
        result = self.node.run(listing=first, second=first[:-1])
        self.assert_unusable(result, 'listing-2.txt: the listing is cut off')


class UnusableListings(Case):
    def test_an_empty_listing(self):
        self.measured_stream()
        self.assertEqual(self.node.listing_text(), '\nTotal Objects: 0\n   Total Size: 0\n')
        self.assert_unusable(self.node.run(), 'the listing is empty: is it the right bucket and prefix?')

    def test_a_listing_of_another_part_of_the_bucket(self):
        self.measured_stream()
        listing = summarized('2026-12-23 05:53:31        464 some/prefix/tenants/one\n')
        self.assert_unusable(self.node.run(listing=listing), 'no database file in the listing')

    def test_a_listing_without_any_term_record(self):
        self.measured_stream()
        self.node.bucket(cut(1, 1, 0), cut(5, 3, 1), log(1, 1, 4, 3))
        self.assert_unusable(self.node.run(), 'no term record')

    def test_a_listing_without_a_newline_at_its_end(self):
        self.measured_case()
        self.assert_unusable(self.node.run(listing=self.node.listing_text()[:-1]), 'the listing is cut off')

    def test_a_listing_cut_in_the_middle_of_a_line(self):
        self.measured_case()
        listing = self.node.object_lines()[:-30]
        self.assert_unusable(self.node.run(listing=listing), 'the listing is cut off: line 8, its last')

    def test_a_listing_without_the_summary_lines(self):
        self.measured_case()
        self.assert_unusable(self.node.run(listing=self.node.object_lines()), 'the listing does not end with '
                             '"Total Objects: N" and "Total Size: M": take the listing with --summarize; it must '
                             'end with its two summary lines')

    def test_a_listing_that_stops_after_the_first_summary_line(self):
        self.measured_case()
        listing = self.node.listing_text().rsplit('\n', 2)[0] + '\n'
        self.assertTrue(listing.endswith('Total Objects: 8\n'))
        self.assert_unusable(self.node.run(listing=listing), 'take the listing with --summarize')

    def test_a_whole_line_missing_from_the_middle_shows_in_the_number_of_objects(self):
        self.measured_case()
        lines = self.node.listing_text().splitlines(True)
        del lines[1]
        self.assert_unusable(self.node.run(listing=''.join(lines)), 'the listing has 7 lines of objects, but its '
                             'summary says 8: lines are missing')

    def test_a_line_exchanged_for_another_shows_in_the_sum_of_the_sizes(self):
        self.measured_case()
        listing = self.node.listing_text().replace('        464 some/prefix/do', '        465 some/prefix/do', 1)
        self.assert_unusable(self.node.run(listing=listing), 'the sizes in the listing add up to 3713, but its '
                             'summary says 3712')

    def test_lines_of_objects_after_the_summary(self):
        self.measured_case()
        listing = self.node.listing_text() + self.node.object_lines()
        self.assert_unusable(self.node.run(listing=listing), 'line 12 of the listing: lines of objects follow the '
                             'summary: two listings in one file?')

    def test_two_listings_in_one_file(self):
        self.measured_case()
        self.assert_unusable(self.node.run(listing=self.node.listing_text() * 2), 'lines of objects follow the '
                             'summary: two listings in one file?')

    def test_an_empty_line_in_the_middle_is_named(self):
        self.measured_case()
        lines = self.node.listing_text().splitlines(True)
        lines.insert(3, '\n')
        self.assert_unusable(self.node.run(listing=''.join(lines)), 'line 4 of the listing is not a line of')

    def test_the_summary_is_read_with_or_without_spaces_and_empty_lines(self):
        self.measured_case()
        lines = self.node.object_lines()
        for summary in ('Total Objects: 8\nTotal Size: 3712\n', '\n   Total Objects: 8\n      Total Size: 3712\n',
                        '\nTotal Objects: 8\n\tTotal Size: 3712 \n', '\n\nTotal Objects: 8\n   Total Size: 3712\n',
                        '\nTotal Objects: 8\n   Total Size: 3712\n\n\n'):
            self.assert_covered(self.node.run(listing=lines + summary))

    def test_summary_lines_in_the_wrong_order_or_twice(self):
        self.measured_case()
        lines = self.node.object_lines()
        for summary in ('\n   Total Size: 3712\nTotal Objects: 8\n', '\nTotal Objects: 8\nTotal Objects: 8\n',
                        '\nTotal Objects: 8\n   Total Size: 3712\n   Total Size: 3712\n'):
            result = self.node.run(listing=lines + summary)
            self.assertEqual((result.status, result.out), (2, ''), summary)

    def test_a_listing_with_the_line_ends_of_windows(self):
        self.measured_case()
        listing = self.node.listing_text().replace('\n', '\r\n')
        self.assert_unusable(self.node.run(listing=listing), 'line 1 of the listing ends with a carriage return: '
                             'the listing has the line ends of Windows')

    def test_a_line_that_is_not_a_listing_line(self):
        self.measured_case()
        listing = 'An error occurred (SlowDown) when calling the ListObjectsV2 operation\n' + self.node.listing_text()
        self.assert_unusable(self.node.run(listing=listing), 'line 1 of the listing is not a line')

    def test_a_listing_of_keys_without_dates_and_sizes(self):
        self.measured_case()
        listing = ''.join(key + '\n' for key in self.node.keys)
        self.assert_unusable(self.node.run(listing=listing), 'line 1 of the listing is not a line')

    def test_two_prefixes_with_database_data(self):
        self.measured_case()
        self.node.bucket(log(1, 1, 4, 3), prefix='a/copy/')
        self.assert_unusable(self.node.run(), 'the listing holds two prefixes')

    def test_a_served_term_of_this_node_that_the_listing_lacks(self):
        self.measured_case()
        self.node.holder(7)
        self.assert_unusable(self.node.run(), 'the listing lacks the term record of it')

    def test_a_served_term_in_a_namespace_that_the_listing_does_not_have(self):
        self.measured_case()
        self.node.holder(1, namespace='d' * 64)
        self.assert_unusable(self.node.run(), 'the listing has nothing of it')

    def test_a_term_that_was_only_proposed_needs_no_term_record(self):
        self.measured_case()
        self.node.holder(7, state=b'0')
        self.assert_covered(self.node.run())

    def test_a_holder_file_with_unknown_content(self):
        self.measured_case()
        self.node.holder(1, state=b'x')
        self.assert_unusable(self.node.run(), 'the content of this holder file is not understood')

    def test_a_holder_file_with_an_unknown_name(self):
        self.measured_case()
        self.node.write('do-%s-shards-01-terms-00000001.holder' % NAMESPACE, b'1x')
        self.assert_unusable(self.node.run(), 'the name of this holder file is not understood')


def dotted_name(node):
    """'os.path.join' for the expression os.path.join; '' for anything that is not such a name."""
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute) and dotted_name(node.value):
        return dotted_name(node.value) + '.' + node.attr
    return ''


class ReadOnly(unittest.TestCase):
    """The script must only read: no write, no network, no other program."""

    ALLOWED_MODULES = {'argparse', 'bisect', 'collections', 'hashlib', 'os', 're', 'shlex', 'stat', 'struct', 'sys'}
    ALLOWED_OS_CALLS = {'os.listdir', 'os.lstat', 'os.stat', 'os.geteuid', 'os.path.join', 'os.path.realpath',
                        'os.path.dirname', 'os.path.samefile'}

    def setUp(self):
        with open(SCRIPT) as file:
            self.tree = ast.parse(file.read())

    def test_it_is_written_in_the_language_of_python_3_8(self):
        with open(SCRIPT) as file:
            ast.parse(file.read(), feature_version=(3, 8))

    def test_it_imports_only_modules_that_it_needs_for_reading(self):
        modules = set()
        for node in ast.walk(self.tree):
            if isinstance(node, ast.Import):
                modules.update(alias.name for alias in node.names)
            self.assertNotIsInstance(node, ast.ImportFrom)
        self.assertLessEqual(modules, self.ALLOWED_MODULES)

    def test_it_opens_files_for_reading_only_and_calls_nothing_that_changes_a_file(self):
        for node in ast.walk(self.tree):
            if not isinstance(node, ast.Call):
                continue
            name = dotted_name(node.func)
            if isinstance(node.func, ast.Name) and node.func.id == 'open':
                modes = [argument.value for argument in node.args[1:2] if isinstance(argument, ast.Constant)]
                self.assertIn(modes, ([], ['rb']), 'open() with a mode other than reading')
                self.assertFalse([keyword for keyword in node.keywords if keyword.arg == 'mode'])
            if name.startswith('os.'):
                self.assertIn(name, self.ALLOWED_OS_CALLS)


if __name__ == '__main__':
    unittest.main()
