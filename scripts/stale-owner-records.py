#!/usr/bin/env python3
"""Which old owner records of a STOPPED node does the bucket cover?

Read-only: it opens files for reading, changes nothing and talks to nobody. The whole procedure,
with the node STOPPED, as a user that can read the node's files (the examples use sudo):

 1. Take two listings of the bucket, the second after the first has ended:

    aws s3 ls --recursive --summarize "s3://BUCKET/PREFIX/do/" > listing-1.txt && echo taken
    aws s3 ls --recursive --summarize "s3://BUCKET/PREFIX/do/" > listing-2.txt && echo taken

 2. See what the script says about every stream of the node:

    sudo python3 stale-owner-records.py /var/lib/coworkerd listing-1.txt listing-2.txt

 3. Make a new, empty directory DIR outside the data directory, and the list of the moves:

    sudo python3 stale-owner-records.py /var/lib/coworkerd listing-1.txt listing-2.txt --mv DIR > moves.txt

 4. Read moves.txt, then run it. It stops at the first command that fails:

    sudo sh -e moves.txt

 5. Check the move. The command is in the last lines of moves.txt, after "# Before you start the
    node, run:"; it is this one with the numbers of that list:

    sudo python3 stale-owner-records.py /var/lib/coworkerd listing-1.txt listing-2.txt --moved DIR --left N:M:D

 6. Start the node only if step 5 ended with "the move is complete and right".

AFTERWARDS KEEP DIR AND moves.txt. Do not delete them: they are the only copy of what was on the
node, and a later release will say when they are no longer needed. To put everything back: stop
the node, move every file of DIR back into owner-records ("mv -n", as in the list), and run step 2
again: it must show the streams as it did before the move.

Take both listings AFTER the node has stopped, the second after the first has ended, and use a
listing only if its command ended with success ("taken" above). Take BUCKET and PREFIX from the
node's own configuration. With --summarize a listing ends with two lines, "Total Objects: N" and
"Total Size: M"; the script requires them and that they agree with the lines of the listing: that
shows that the command went through to its end and that no line was lost on the way into the file.
Two listings are needed because other nodes can still write while a listing is taken, and nothing
in one listing shows that: the script goes on only if both show the same names and sizes of what
its verdicts use. A copy of the first listing is no second listing: it shows nothing new, and the
script cannot tell a copy from a listing that was taken again; take the second one again. For a
database that it judges, the compared names are the cuts, the snapshots, the log files that begin
at or below L, the deletion marks and unknown names, and the term records of its shard. Log files
that begin above L are not compared: a node that still writes to the database adds one every few
seconds, and no verdict uses them.

This script is for nodes of coworkerd 0.7.2 and later. The files of 0.7.0 and 0.7.1 have another
layout, in owner-records and in the bucket: the script refuses them, and coworkerd 0.7.2 and later
do not read them either.

Needs Python 3.8 or later (standard library only): it is tested with Python 3.9 and 3.12 and uses
nothing newer than 3.8 by the documentation. The verdict is drawn from the names and sizes
in the listing and from the node's own files, not from the content of the files in the bucket: it
holds for a bucket whose files are intact.

What the script checks of a listing, and refuses otherwise: every line is a line of `aws s3 ls
--recursive` with plain line ends, and the two summary lines at its end agree with them; all
database data is under one prefix; it has database files and term records; it has the term
record of every term that this node served alone (a .holder file whose first byte is 1) and of
every term whose files a verdict rests on; it has the cut that a later cut names; and it shows
what this node itself saw in the bucket: for every stream in owner-records, also those with
nothing open, the term record of its term and files for the commits 1 to "published" (unless the
database or its namespace was deleted since). Such a stream catches removed files only where no
other listed file covers the same commits. What it CANNOT see: a listing taken before the
node stopped, if nothing that the node saw is missing in it; a listing of an older copy of the
same bucket under the same key names, which cannot be told from the real one; lines that were
taken out together with a matching change of the summary. Do not use it on a cluster where a 0.7.2 node
ran after the first merge or snapshot of a 0.7.3 node. Do not use it when files of the bucket were
removed by hand or by a lifecycle rule.

A stream is what this node wrote for one database in one term:
owner-records/do-<namespace>-objects-<object>-<database>-<term>.recovery and the .commit files with
the same stem. They belong together: move all of them or none, never a .holder file, and only to a
place outside the node's data directory. For every stream that has handed out commits and is not
settled it prints the five numbers of its .recovery file (registered, exposed, published, settled,
basis), what the bucket holds, and one of

    COVERED       may be moved aside. All of this holds: L = max(exposed, published) is at least 1;
                  the oldest cut of a later term begins exactly at L + 1 and no later one begins
                  earlier; every cut that a later cut names as its predecessor is listed, if
                  it is of a later term too; the bucket has no snapshot of a later term; the
                  files that a reader would use cover 1 to L without a gap and none of them is
                  empty; the term record of the stream's term, of a later term and of every term
                  whose files are used are in the listing; the node has no .holder file of that
                  term; the stream has no other files; every record from published + 1 to exposed
                  is there and names this stream and its shard; above L there is no record, or
                  the single record L + 1 that the owner wrote and never handed out
    DO NOT TOUCH  anything else, with the reason: this node may hold a confirmed commit that is
                  nowhere else

Files that a reader would use: a file of term f counts only if no cut of a later term begins at or
before its end and no snapshot of a later term ends before its end; else it belongs to a branch
that was given up. A stream of a term that this node served alone (it has the .holder file of that
term) is never COVERED: when the node returns from such a term it needs a journal of the term, and
stops with "no owner journal for this term" if it finds none. D1 databases are database 0 of one
object of their namespace and are judged in the same way.

--files prints the names of the files of the covered streams, one per line; --mv DIR prints the
commands that move them to DIR, with full paths (it does not run them). DIR must exist, be EMPTY
(make a new one for every move) and lie outside the data directory. If DIR is on another file
system, every move is a copy and a delete, and the list says so in its first line: an interrupted
copy leaves half a file, which the check of the finished move finds by the length of every
record. The commands use "mv -n", which never replaces a file; on some systems (macOS) it skips
an existing target without an error, which cannot happen in an empty directory. KEEP THAT LIST:
it is the only record of what was moved, and its last lines say how many streams and files
owner-records must still hold after the move. That count shows a stream that was to stay and is
gone; it does not show that everything that was to move arrived in DIR: compare DIR with the
list also when the count is right. Exit status: 0 no stream is marked DO NOT TOUCH, 1 at least
one is, 2 the call or the listings are not usable, or the script itself failed (then no verdict
is printed, or none may be used). Move nothing of a stream that is marked DO NOT TOUCH.

After the move and BEFORE the node starts, check the move, with the same two listings:

    sudo python3 stale-owner-records.py /var/lib/coworkerd listing-1.txt listing-2.txt --moved DIR

It reads only, and it does not use the list. It says "the move is complete and right" only if all
of this holds: every stream with a file in DIR is in DIR with all its .recovery and .commit files
and has nothing left in owner-records; every stream in DIR, judged from its files in DIR by the
same rule as above (with the .holder files of owner-records and the two listings), is COVERED;
nothing is found in owner-records that stops a node at its start; and DIR holds nothing else.
Otherwise it names the stream or the file: "MOVED IN PART" (move the rest or put these back),
"MOVED BUT NOT COVERED" (put these files back), "BROKEN IN owner-records" (the node will not
start). In owner-records it looks at what the node's scan at its start looks at: the names that
end in .recovery or .commit, the numbers of the records against the .recovery file, and of every
record that the scan reads its header and its length. It does not check the content of a record
or that one record follows from the one before, as the node does: it never says that the node
will start, only that nothing was found that would stop it. It sees the two directories and
nothing else: files of a stream that were taken to any other place are not seen. For that the
check command in the list carries, as --left N:M:D, the number of streams and of their files that
owner-records must still hold and a digest D of all the names that must stay there, .holder files
too, and the check compares them with what it finds; without --left it prints what it finds, for
you to compare with the last lines of the list. One loss no check can
see: the one record of a moved stream that its owner wrote and never handed out, when it is in
neither directory. The list that you kept is the only record of it: compare DIR with the list.
Exit status: 0 the move is complete and right, 1 it is not, 2 a directory or a listing is not
usable or DIR is empty.

A node with a stream moved only in part can stop when it starts, and its message does not name
the stream:
    "owner record without its recovery journal"   a .recovery file was moved, records were not
    "missing exposed owner tail"                  records were moved, the .recovery file was not
    "gap in local owner history"                  some records in the middle were moved
Rely on the check with --moved. Running the script again with listings names most streams that
were moved in part, not all: a stream of which only the one record above "published" was moved
looks like a stream with nothing open, and the node starts with it.
"""
import argparse
import bisect
import collections
import hashlib
import os
import re
import shlex
import stat
import struct
import sys

# The product accepts a namespace only with exactly 1,024 shards (common/state/namespaces.c++,
# validate() and Record::shards(); docs/bucket-format.md "In 0.7 each has exactly 1,024 shards").
SHARDS_PER_NAMESPACE = 1024
MAX_UINT64 = 2 ** 64 - 1
# The values of DeletionBasis in node/data/owner-recovery.h.
BASIS_FACET = 1
BASIS_NAMESPACE = 2
BASIS_REGISTRATION_GONE = 3
BASIS_SUPERSEDED = 4

ASK = 'ask in the issues of the project (github.com/coworkerd/coworkerd/issues) before you touch anything'
PUT_BACK = 'finish the move by the list that was kept, or put the files back'
NEVER_HANDED_OUT = ('record %d was written and never handed out: it was never confirmed to a client; '
                    'it moves with the other files and stays in them')
# The refusal that matters most: a later owner began at or before the last commit handed out.
# "May be missing": a late cut outside the chain that a reader selects also draws a line here.
COMMITS_MAY_BE_MISSING = ('this node holds commits %d..%d of this database that may be missing from the '
                          'selected history of the bucket (the cut of term %d begins at %d); they may have '
                          'been confirmed to a client; other nodes may serve the database without them')
LEAVE_AND_REPORT = 'leave the files as they are and report it in issue 1071 (github.com/coworkerd/coworkerd)'
NEW_LISTINGS = 'take two new complete listings of this bucket and run again'
DO_NOT_MOVE = 'Move nothing of a stream that is marked DO NOT TOUCH.'

# What a node says when it starts with a stream moved only in part (owner-inventory.c++).
NODE_SAYS_NO_JOURNAL = 'owner record without its recovery journal'
NODE_SAYS_NO_TAIL = 'missing exposed owner tail'
NODE_SAYS_GAP = 'gap in local owner history'
NODE_SAYS_NO_ADMISSION = 'incomplete terminal admission'
MOVE_HEADER = ('# Keep this list. It is the only record of what was moved; '
               'a stream moved only in part can stop the node when it starts.')
MOVE_CHECK = '# Before you start the node, run: '
MOVE_COMPARE = ('compare the target directory with this list also when the count is right: the count shows a '
                'stream that was to stay and is gone, not that everything that was to move arrived')

HEX64 = '[0-9a-f]{64}'
HEX16 = '[0-9a-f]{16}'
HEX8 = '[0-9a-f]{8}'
DECIMAL = '0|[1-9][0-9]*'

# ownerStem() in node/data/keys.c++: the database prefix with '/' replaced by '-', then the term.
STEM = 'do-(%s)-objects-(%s)-(%s)-(%s)' % (HEX64, HEX64, HEX8, HEX8)
STEM_NAME = re.compile(STEM)
STEM_PREFIX = re.compile('(%s)(.*)' % STEM, re.DOTALL)
# OwnerFiles::path() in node/data/owner-files.c++; the scan in owner-inventory.c++ refuses a
# position that is zero or has a leading zero.
RECORD_ENDING = re.compile(r'-([1-9][0-9]*)\.commit')
LOOSE_STREAM_ENDING = re.compile(r'(\.recovery|-\d+\.commit)$')
# receiptName() in node/data/owner-receipt.h: the term key with '/' replaced by '-', then .holder.
HOLDER_NAME = re.compile(r'do-(%s)-shards-(%s)-terms-(%s)\.holder' % (HEX64, DECIMAL, HEX8))

# The two lines that `aws s3 ls --summarize` writes after the objects, after an empty line:
#
#     Total Objects: 164005
#        Total Size: 38119628
#
# THE ONE PLACE TO CORRECT if the tool writes them differently. Spaces around them do not matter.
SUMMARY_OBJECTS = re.compile(r'\s*Total Objects: (\d+)\s*')
SUMMARY_SIZE = re.compile(r'\s*Total Size: (\d+)\s*')
WITH_SUMMARY = 'take the listing with --summarize; it must end with its two summary lines'
NOT_A_LISTING_LINE = 'line %d of the listing is not a line of "aws s3 ls --recursive"'
NOT_SEEN = ('the listing does not show what this node itself saw in the bucket (%s): it is older, of another '
            'bucket, or files were removed, or the bucket changed while the listing was taken: take both '
            'listings again; if the same line comes twice, ask in the issues of the project '
            '(github.com/coworkerd/coworkerd/issues); no verdict')
OTHER_FILE_SYSTEM = ('# The target is on another file system: every move is a copy and a delete; run the check of '
                     'the finished move before you start the node.')
LEFT = re.compile(r'(%s):(%s):([0-9a-f]{12})' % (DECIMAL, DECIMAL))
NO_PERMISSION = "cannot read %s: run this as a user that can read the node's files (the examples use sudo)"
# The directories that a node keeps in its data directory (node/durable-log.c++).
NODE_DIRECTORIES = ('owner-records', 'do', 'partner-records')
# The layout of coworkerd 0.7.0 and 0.7.1 (bucket format 1), which this script does not read and
# which 0.7.2 and later do not read either. There every term has a generation before it: decimal
# in the names of owner-records ("...-<database>-<generation>-<term>.recovery"), eight hex digits
# before sixteen in the names of the bucket; and a shard's terms lie under "epochs/", not "terms/".
# No name of 0.7.2 and later has these forms. (Under "members/" a bucket of 0.7.2 has "epochs/"
# too: those keys are not under "do/<namespace>/shards/" and are not looked at.)
OLD_STREAM_NAME = re.compile(r'do-%s-objects-%s-%s-(?:%s)-(?:%s)(?:\.recovery|\.ranges|-(?:%s)\.commit)'
                             % (HEX64, HEX64, HEX8, DECIMAL, DECIMAL, DECIMAL))
OLD_HOLDER_NAME = re.compile(r'do-%s-shards-(?:%s)-epochs-%s\.holder' % (HEX64, DECIMAL, HEX16))
OLD_TERMS = 'epochs/'
OLD_BUCKET_FILE = re.compile(r'(?:log[01]-%s-%s|snapshot-%s|cut-%s)-%s-%s(?:\.ltx|-%s-%s)'
                             % (HEX16, HEX16, HEX16, HEX16, HEX8, HEX16, HEX8, HEX16))
OLD_LAYOUT = ('these files were written by coworkerd 0.7.0 or 0.7.1 (%s). This script reads the layout of 0.7.2 '
              'and later only, and coworkerd 0.7.2 and later do not read these files either. Move nothing.')
# One line of `aws s3 ls --recursive`: date, time, size, key.
LISTING_LINE = re.compile(r'\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2} +(\d+) (.+)')
# docs/durable-data-format.md section 2 and parseKey() in node/data/keys.c++.
NAMESPACE_KEY = re.compile(r'((?:.*?/)?)do/(%s)/(.*)' % HEX64, re.DOTALL)
SHARD_KEY = re.compile(r'shards/(%s)/(.*)' % DECIMAL, re.DOTALL)
TERM_NAME = re.compile(r'terms/(%s)(\.end)?' % HEX8)
DATABASE_KEY = re.compile(r'objects/(%s)/(%s)/(.+)' % (HEX64, HEX8), re.DOTALL)
FACET_END_KEY = re.compile(r'objects/(%s)/facets/(%s)(\.deleted|\.delete-%s)' % (HEX64, HEX8, HEX8))
# fileName() and parseFileName() in node/data/keys.c++: positions have 16 hex digits, terms 8.
LOG_NAME = re.compile(r'log[01]-(%s)-(%s)-(%s)\.ltx' % (HEX16, HEX16, HEX8))
SNAPSHOT_NAME = re.compile(r'snapshot-(%s)-(%s)\.ltx' % (HEX16, HEX8))
# cut-<first position of the term>-<term of the cut>-<term of the cut before it, zeros if none>
CUT_NAME = re.compile(r'cut-(%s)-(%s)-(%s)' % (HEX16, HEX8, HEX8))

# header() in node/data/journal-entry.c++: magic, namespace, object, then little-endian database
# (4 bytes), shard (4), term (8), position (8). readShard() in owner-inventory.c++ reads the shard
# of a stream from here.
RECORD_MAGIC = b'COWOWN01'
RECORD_NUMBERS = struct.Struct('<IIQQ')
RECORD_NAMED_BYTES = len(RECORD_MAGIC) + 64 + 64 + RECORD_NUMBERS.size
# OWNER_HEADER and OWNER_DIGEST in node/data/journal-entry.h; the last eight bytes of the header are
# the length of the frames. A record is exactly header + frames + digest long (journal::read()).
RECORD_HEADER_BYTES = 205
RECORD_DIGEST_BYTES = 32
RECORD_FRAMES_LENGTH = struct.Struct('<Q')

Database = collections.namedtuple('Database', 'namespace object number')
Recovery = collections.namedtuple('Recovery', 'registered exposed published settled basis')
Cut = collections.namedtuple('Cut', 'term start previous size name')
Span = collections.namedtuple('Span', 'start end term size name')
Verdict = collections.namedtuple('Verdict', 'reasons reach later_cuts')
Wanted = collections.namedtuple('Wanted', 'databases shards')
Witness = collections.namedtuple('Witness', 'stem database term recovery')


class Reason(collections.namedtuple('Reason', 'cause advice joint')):
    """Why a stream is not COVERED, and what to do about it then. The main mode prints both; the
    check of a finished move prints the cause and gives its own advice."""

    __slots__ = ()

    def __str__(self):
        return self.cause + self.joint + self.advice


def reason(cause, advice, joint=': '):
    return Reason(cause, advice, joint)


class Unusable(Exception):
    """The call or the listing is not usable: exit status 2, no verdict."""


class Unreadable(Exception):
    """A file of the node is not what the product would have written."""


class StreamFiles:
    """The names in owner-records that begin with one stem."""

    def __init__(self):
        self.has_recovery = False
        self.records = {}
        self.others = []

    def movable_names(self, stem):
        """The .recovery file and every record, and nothing else, in the order of a sorted directory."""
        return sorted([stem + '.recovery'] + list(self.records.values()))

    def present_names(self, stem):
        """Every name of the stream that is there, in the order of a sorted directory."""
        recovery = [stem + '.recovery'] if self.has_recovery else []
        return sorted(recovery + list(self.records.values()) + self.others)


class BucketDatabase:
    """What the listing shows in the directory of one database."""

    def __init__(self):
        self.spans = []
        self.snapshots = []
        self.cuts = []
        self.unknown = []
        self.deletions = []


class Listing:
    """What the script keeps of the listing."""

    def __init__(self):
        self.prefix = None
        self.objects = 0
        self.total_size = 0
        self.database_files = 0
        self.term_record_count = 0
        # Of the wanted shards only: a bucket can hold millions of term records.
        self.term_records = set()
        self.newest_term = {}
        self.namespaces = set()
        self.highest_shard = {}
        self.databases = collections.defaultdict(BucketDatabase)
        # To compare two listings: for every shard the keys of its term records and their ends,
        # with their sizes.
        self.term_keys = collections.defaultdict(dict)


# ---------------------------------------------------------------------------------------------
# The node's directory


def parse_stem(stem):
    """The database and the term that a stem names, or None."""
    match = STEM_NAME.fullmatch(stem)
    if not match:
        return None
    term = int(match[4], 16)
    if term == 0:
        return None
    return Database(match[1], match[2], int(match[3], 16)), term


def refuse_old_names(names, directory):
    """End the run when a directory holds a name in the layout of coworkerd 0.7.0 and 0.7.1."""
    for name in sorted(names):
        if OLD_STREAM_NAME.fullmatch(name) or OLD_HOLDER_NAME.fullmatch(name):
            raise Unusable(OLD_LAYOUT % ('%s in %s' % (name, directory)))


def group_names(names):
    """Group the names in owner-records: streams by stem, misnamed stream files, holder files."""
    streams = collections.defaultdict(StreamFiles)
    misnamed = collections.defaultdict(list)
    holders = []
    for name in sorted(names):
        match = STEM_PREFIX.fullmatch(name)
        if match and parse_stem(match[1]):
            add_stream_file(streams[match[1]], name, match[6])
        elif LOOSE_STREAM_ENDING.search(name):
            misnamed[LOOSE_STREAM_ENDING.sub('', name)].append(name)
        elif name.endswith('.holder'):
            holders.append(name)
    return streams, misnamed, holders


def record_number(ending):
    """The position that the ending of a record's name gives, as a node reads it, or None.

    parseNumber() in node/data/owner-inventory.c++: decimal, no leading zero, not zero, and
    not beyond 64 bits.
    """
    record = RECORD_ENDING.fullmatch(ending)
    if record and int(record[1]) <= MAX_UINT64:
        return int(record[1])
    return None


def add_stream_file(files, name, ending):
    """Note one name of a stream as its .recovery file, one of its records, or something else."""
    number = record_number(ending)
    if ending == '.recovery':
        files.has_recovery = True
    elif number:
        files.records[number] = name
    else:
        files.others.append(name)


def is_directory(path):
    """Whether the path is a directory. A path that this user may not look at is not "no": the
    PermissionError goes up to main(), like every other one, and ends the run without a verdict."""
    try:
        return stat.S_ISDIR(os.stat(path).st_mode)
    except PermissionError:
        raise
    except OSError:
        return False


def read_regular_file(path, limit):
    """The first bytes of a regular file; a link or anything else is refused."""
    if not stat.S_ISREG(os.lstat(path).st_mode):
        raise Unreadable('is not a regular file')
    with open(path, 'rb') as file:
        return file.read(limit)


def recovery_field(text):
    """One number as field() in node/data/owner-recovery.c++ reads it."""
    if not re.fullmatch(DECIMAL, text) or int(text) > MAX_UINT64:
        raise Unreadable('has a field that is not a number: %r' % text[:20])
    return int(text)


def read_recovery(root, stem, database):
    """The five numbers of a .recovery file, checked as RecoveryJournal::read() checks them."""
    name = stem + '.recovery'
    try:
        content = read_regular_file(os.path.join(root, name), 4096).decode('ascii')
    except PermissionError:
        raise
    except (OSError, UnicodeDecodeError) as error:
        raise Unreadable('cannot be read (%s)' % type(error).__name__)
    lines = content.split('\n')
    if lines[0] != name:
        raise Unreadable('cannot be read: its first line is not its own name')
    if len(lines) != 7 or lines[6] != '':
        raise Unreadable('cannot be read: not exactly five numbers after its name')
    try:
        recovery = Recovery(*[recovery_field(text) for text in lines[1:6]])
    except Unreadable as error:
        raise Unreadable('cannot be read: it %s' % error)
    problem = recovery_range_problem(recovery, database)
    if problem:
        raise Unreadable('cannot be read: ' + problem)
    return recovery


def recovery_range_problem(recovery, database):
    """The range checks of RecoveryJournal::read(), in its order."""
    registered, exposed, published, settled, basis = recovery
    handed_out = max(exposed, published)
    if registered > 1 or basis > BASIS_SUPERSEDED or bool(settled) != bool(basis):
        return 'registered, settled and basis do not fit together'
    if settled and (settled < exposed or settled < published):
        return 'settled lies before exposed or published'
    if basis == BASIS_FACET and database.number == 0:
        return 'a facet basis on database 0'
    if basis == BASIS_REGISTRATION_GONE and not registered:
        return 'a registration basis without a registration'
    if basis == BASIS_SUPERSEDED and not (registered and settled > published and settled - handed_out <= 1):
        return 'a superseded basis with a wrong boundary'
    return None


def record_problem(root, name, database, term, shard, number):
    """Why a .commit file is not the record of this stream at this position, or None."""
    path = os.path.join(root, name)
    try:
        header = read_regular_file(path, RECORD_HEADER_BYTES)
        length = os.lstat(path).st_size
    except PermissionError:
        raise
    except (OSError, Unreadable) as error:
        return 'record %d cannot be read (%s)' % (number, error)
    names = RECORD_MAGIC + database.namespace.encode() + database.object.encode()
    if len(header) < RECORD_HEADER_BYTES or header[:len(names)] != names:
        return 'record %d does not name this database' % number
    in_database, in_shard, in_term, in_number = RECORD_NUMBERS.unpack(header[len(names):RECORD_NAMED_BYTES])
    if (in_database, in_term, in_number) != (database.number, term, number):
        return 'record %d does not name this stream and position' % number
    if in_shard != shard:
        return 'record %d was written for shard %d, not %d' % (number, in_shard, shard)
    frames = RECORD_FRAMES_LENGTH.unpack(header[-RECORD_FRAMES_LENGTH.size:])[0]
    if length != RECORD_HEADER_BYTES + frames + RECORD_DIGEST_BYTES:
        return ('record %d is %d bytes long, its header says %d: the file is not whole'
                % (number, length, RECORD_HEADER_BYTES + frames + RECORD_DIGEST_BYTES))
    return None


def shard_of(object_id):
    """shardOf() in node/data/keys.c++: the first 16 digits of the object id, modulo the shards."""
    return int(object_id[:16], 16) % SHARDS_PER_NAMESPACE


def holder_name(namespace, shard, term):
    """receiptName() in node/data/owner-receipt.h."""
    return 'do-%s-shards-%d-terms-%08x.holder' % (namespace, shard, term)


# ---------------------------------------------------------------------------------------------
# The listing


def read_listing(path, wanted):
    """Read one listing made with `aws s3 ls --recursive --summarize`; keep what is wanted of it."""
    listing = Listing()
    tail = []
    ended = True
    number = 0
    try:
        with open(path, encoding='utf-8', errors='surrogateescape', newline='\n') as lines:
            for number, line in enumerate(lines, 1):
                ended = line.endswith('\n')
                text = line[:-1] if ended else line
                if text.endswith('\r'):
                    raise Unusable('line %d of the listing ends with a carriage return: the listing has the '
                                   'line ends of Windows; take it again where line ends are plain' % number)
                match = LISTING_LINE.fullmatch(text)
                if match and not tail:
                    listing.objects += 1
                    listing.total_size += int(match[1])
                    add_key(listing, match[2], int(match[1]), wanted)
                elif text.strip():
                    tail.append((number, text, bool(match)))
                    check_tail(tail)
                elif not tail:
                    tail.append((number, text, False))
    except PermissionError:
        raise
    except OSError as error:
        raise Unusable('cannot read the listing: %s' % error)
    if not ended:
        raise Unusable('the listing is cut off: line %d, its last, does not end with a newline' % number)
    check_summary(listing, tail)
    if not listing.database_files:
        raise Unusable('no database file in the listing: is it the listing of the right bucket and '
                       'prefix, down to "do/"?')
    if not listing.term_record_count:
        raise Unusable('no term record ("do/<namespace>/shards/<n>/terms/<term>") in the listing: '
                       'it is not complete')
    return listing


def check_tail(tail):
    """Refuse at once what cannot be the end of a listing: after the last object come an empty
    line and the two summary lines, in their order, and then at most empty lines."""
    lines = [entry for entry in tail if entry[1].strip()]
    number, text, is_object = lines[-1]
    if is_object and any(SUMMARY_OBJECTS.fullmatch(each[1]) for each in lines[:-1]):
        raise Unusable('line %d of the listing: lines of objects follow the summary: two listings in one file?'
                       % number)
    expected = (SUMMARY_OBJECTS, SUMMARY_SIZE)
    if len(lines) > len(expected) or not expected[len(lines) - 1].fullmatch(text):
        # The first line that is out of place: an empty line in the middle, or this one.
        raise Unusable(NOT_A_LISTING_LINE % tail[0][0])


def check_summary(listing, tail):
    """Require the two summary lines at the end and that they agree with the lines read.

    They show what nothing else in a listing shows: that the listing command went through to its
    end, and that no line was lost between the bucket and the file. tail: the lines after the
    last line of an object that are not empty (and an empty one before them), with their numbers.
    """
    lines = [text for _, text, _ in tail if text.strip()]
    if len(lines) != 2:
        raise Unusable('the listing does not end with "Total Objects: N" and "Total Size: M": ' + WITH_SUMMARY)
    objects = int(SUMMARY_OBJECTS.fullmatch(lines[0])[1])
    size = int(SUMMARY_SIZE.fullmatch(lines[1])[1])
    if objects != listing.objects:
        raise Unusable('the listing has %d lines of objects, but its summary says %d: lines are missing; %s'
                       % (listing.objects, objects, WITH_SUMMARY))
    if size != listing.total_size:
        raise Unusable('the sizes in the listing add up to %d, but its summary says %d: lines are missing or '
                       'changed; %s' % (listing.total_size, size, WITH_SUMMARY))
    if not objects:
        raise Unusable('the listing is empty: is it the right bucket and prefix?')


def add_key(listing, key, size, wanted):
    """Note one key of the listing; keys outside "do/<namespace>/" are of no concern here."""
    match = NAMESPACE_KEY.fullmatch(key)
    if not match:
        return
    prefix, namespace, rest = match.groups()
    if listing.prefix is None:
        listing.prefix = prefix
    if prefix != listing.prefix:
        raise Unusable('the listing holds two prefixes with database data, "%sdo/" and "%sdo/": '
                       'list one of them' % (listing.prefix, prefix))
    listing.namespaces.add(namespace)
    shard = SHARD_KEY.fullmatch(rest)
    if shard:
        if shard[2].startswith(OLD_TERMS):
            raise Unusable(OLD_LAYOUT % ('%s in the listing' % key))
        add_shard_key(listing, namespace, int(shard[1]), shard[2], size, wanted.shards)
        return
    facet_end = FACET_END_KEY.fullmatch(rest)
    if facet_end:
        database = Database(namespace, facet_end[1], int(facet_end[2], 16))
        if database in wanted.databases:
            listing.databases[database].deletions.append('facets/' + facet_end[2] + facet_end[3])
        return
    file = DATABASE_KEY.fullmatch(rest)
    if file:
        if OLD_BUCKET_FILE.fullmatch(file[3]):
            raise Unusable(OLD_LAYOUT % ('%s in the listing' % key))
        listing.database_files += 1
        database = Database(namespace, file[1], int(file[2], 16))
        if database in wanted.databases:
            add_database_file(listing.databases[database], file[3], size)


def add_shard_key(listing, namespace, shard, rest, size, wanted_shards):
    """Note the shard number and, for a wanted shard, a term record or its end."""
    listing.highest_shard[namespace] = max(shard, listing.highest_shard.get(namespace, 0))
    term = TERM_NAME.fullmatch(rest)
    if not term:
        return
    # Only the record itself proves a term; ".end" says how it ended (parseTermPosition()).
    number = int(term[1], 16)
    is_record = not term[2] and number > 0
    listing.term_record_count += is_record
    if (namespace, shard) not in wanted_shards:
        return
    name = 'do/%s/shards/%d/%s' % (namespace, shard, rest)
    if size == 0:
        # A node writes an encoded term into a term record (node/data/bucket-terms.h).
        raise Unusable('%s is empty in the listing: a node writes no empty term record; %s' % (name, ASK))
    listing.term_keys[(namespace, shard)][name] = size
    if is_record:
        listing.term_records.add((namespace, shard, number))
        listing.newest_term[(namespace, shard)] = max(number, listing.newest_term.get((namespace, shard), 0))


def add_database_file(bucket, name, size):
    """Sort one name of a database directory; valid() in node/data/keys.c++ decides what counts."""
    log = LOG_NAME.fullmatch(name)
    snapshot = SNAPSHOT_NAME.fullmatch(name)
    cut = CUT_NAME.fullmatch(name)
    if log and 1 <= int(log[1], 16) <= int(log[2], 16) and int(log[3], 16) > 0:
        bucket.spans.append(Span(int(log[1], 16), int(log[2], 16), int(log[3], 16), size, name))
    elif snapshot and int(snapshot[1], 16) >= 1 and int(snapshot[2], 16) > 0:
        bucket.spans.append(Span(1, int(snapshot[1], 16), int(snapshot[2], 16), size, name))
        bucket.snapshots.append(Span(1, int(snapshot[1], 16), int(snapshot[2], 16), size, name))
    elif cut and valid_cut(int(cut[1], 16), int(cut[2], 16), int(cut[3], 16)):
        bucket.cuts.append(Cut(int(cut[2], 16), int(cut[1], 16), int(cut[3], 16), size, name))
    else:
        bucket.unknown.append(name)


def valid_cut(start, term, previous):
    """A cut names a term before its own, or none; one that begins at 1 names none."""
    if start < 1 or term < 1:
        return False
    return previous == 0 or (start > 1 and previous < term)


def read_listings(paths, wanted):
    """Read the two listings; a refusal names the file that it is about."""
    listings = []
    for path in paths:
        try:
            listings.append(read_listing(path, wanted))
        except Unusable as error:
            raise Unusable('%s: %s' % (path, error))
    return listings


def wanted_of(streams, holders):
    """What to keep of a listing: the databases of the node's streams, and the shards that a
    stream or a .holder file names."""
    databases = {parse_stem(stem)[0] for stem in streams}
    shards = {(database.namespace, shard_of(database.object)) for database in databases}
    for name in holders:
        match = HOLDER_NAME.fullmatch(name)
        if match:
            shards.add((match[1], int(match[2])))
    return Wanted(databases, shards)


def check_witnesses(listing, witnesses):
    """Refuse a listing that does not show what this node itself saw in the bucket.

    Every stream with a readable .recovery file is a witness, the quiet and the settled ones too.
    The node held the stream's term, so the term record exists. It saw the commits 1 to
    "published" in the bucket (RecoveryJournal::published(), inherit() and reopen() take that
    number from files in the bucket only), and a file is replaced before it is removed (docs/
    durable-data-format.md section 5): a later complete listing of the same bucket still has
    files for them. ANY listed file serves here: the stricter count of counting_spans() is right
    for COVERED, but it would refuse an honest listing with a late cut outside the chain.

    Not a witness, because an honest listing can lack it:
    - a stream that the node itself settled because the facet, the namespace or the registration
      is gone (basis 1, 2, 3): its files are removed;
    - a stream of a namespace of which the listing has no key at all: a deleted namespace goes
      with all its keys, the term records too. If no namespace of the node is there, it is
      another bucket, and that is refused;
    - a stream of a database with a deletion mark or request in the listing;
    - the commits from the begin of a later cut on: files that a later cut cut off may have
      been removed since. The commits before it must still be there.
    A namespace that is being deleted while the listing is taken can be refused here: wait.
    """
    present = [witness for witness in witnesses if witness.database.namespace in listing.namespaces]
    if witnesses and not present:
        raise Unusable(NOT_SEEN % 'it has no key of any namespace that this node has streams of')
    for stem, database, term, recovery in present:
        bucket = listing.databases.get(database, BucketDatabase())
        if bucket.deletions:
            continue
        shard = shard_of(database.object)
        if (database.namespace, shard, term) not in listing.term_records:
            raise Unusable(NOT_SEEN % ('stream %s: the term record of term %d of shard %d is not listed'
                                       % (stem, term, shard)))
        later_begins = [cut.start for cut in bucket.cuts if cut.term > term]
        seen = min([recovery.published] + [begin - 1 for begin in later_begins])
        reach = covered_through(bucket.spans)
        if reach < seen:
            raise Unusable(NOT_SEEN % ('stream %s: this node saw the commits 1 to %d of its database in the '
                                       'bucket, the listing has files for 1 to %d only' % (stem, seen, reach)))


def carry_shard_numbers(first, second):
    """Let the second listing, which the verdicts are read from, know the highest shard number
    that either listing has of a namespace: a shard number that does not fit this script
    (listing_reasons()) counts in whichever listing it stands."""
    for namespace, highest in first.highest_shard.items():
        second.highest_shard[namespace] = max(highest, second.highest_shard.get(namespace, 0))


def check_listing(path, listing, root, holders, witnesses):
    """The checks of one listing against the node's own files; a refusal names the listing."""
    try:
        check_holders(root, holders, listing)
        check_witnesses(listing, witnesses)
    except Unusable as error:
        raise Unusable('%s: %s' % (path, error))


def compared_keys(listing, database, handed_out):
    """What a verdict on this database uses of a listing: keys with their sizes.

    These are every cut, every snapshot, every log file that begins at or below L (the largest L
    of the streams judged in this database), the deletion marks and requests, and the unknown
    names. A log file that begins above L is left out: an owner that still writes adds one every
    few seconds, and two listings would never be alike. Leaving them out changes no verdict:
    (1) Coverage of 1 to L is built from files in the order of their begin; a file that begins
        above L can only add positions above L. Only cuts and snapshots take a file out of the
        count, never a log.
    (2) An owner change or a snapshot between the two listings shows as a new cut or a new
        snapshot, and those are compared, whatever their position.
    (3) When an owner merges files above L with files at or below L, the merged file begins at
        or below L and is compared, and so are the files that it replaces.
    The other reasons of judge() use only cuts, snapshots, the files that count for 1 to L, the
    marks, the unknown names and the term records. Unknown names and marks are compared by name.
    """
    bucket = listing.databases.get(database, BucketDatabase())
    directory = 'do/%s/objects/%s/' % (database.namespace, database.object)
    keys = {}
    for file in bucket.cuts + bucket.snapshots + [span for span in bucket.spans if span.start <= handed_out]:
        keys['%s%08x/%s' % (directory, database.number, file.name)] = file.size
    for name in bucket.unknown:
        keys['%s%08x/%s' % (directory, database.number, name)] = None
    for name in bucket.deletions:
        keys[directory + name] = None
    return keys


def different_keys(before, after):
    """The keys that only one of the two has, or that the two have with different sizes."""
    both = set(before) & set(after)
    return sorted((set(before) | set(after)) - both) + sorted(key for key in both if before[key] != after[key])


def check_same(first, second, judged):
    """Refuse two listings that differ in what the verdicts use.

    A listing in pages is not one moment, and other owners can still write while it is taken. A
    tool may read from a listing only when a second one, started after the first ended, shows the
    same names (docs/durable-data-format.md section 3). judged: for every database with an open
    stream, the largest L of its open streams.
    """
    if first.prefix != second.prefix:
        raise Unusable('the two listings are of two prefixes, "%sdo/" and "%sdo/": %s'
                       % (first.prefix, second.prefix, NEW_LISTINGS))
    different = []
    for database, handed_out in judged.items():
        shard = (database.namespace, shard_of(database.object))
        different.extend(different_keys(first.term_keys.get(shard, {}), second.term_keys.get(shard, {})))
        different.extend(different_keys(compared_keys(first, database, handed_out),
                                        compared_keys(second, database, handed_out)))
    if different:
        # The first in the order of a listing.
        raise Unusable('the two listings differ in %s: the bucket changed between them, or one of them is '
                       'not complete; %s' % (min(different), NEW_LISTINGS))


def check_holders(root, holders, listing):
    """Refuse a listing that lacks a term this node served alone: it is not this node's bucket,
    or not all of it.

    The node writes the .holder file with a first byte 0 BEFORE it tries to create the term record
    (roster() in node/data/owner-inventory.c++, called before createOnce() in bucket-terms.h), so
    a 0 proves nothing. The first preparation of a database in that term changes the byte to 1
    (OwnerFiles::prepare()); by then the term record exists, and only the deletion of the whole
    namespace removes it. The listing cannot tell a deleted namespace from a wrong bucket: refuse.
    """
    for name in holders:
        match = HOLDER_NAME.fullmatch(name)
        term = int(match[3], 16) if match else 0
        if term == 0:
            raise Unusable('owner-records/%s: the name of this holder file is not understood' % name)
        try:
            state = read_regular_file(os.path.join(root, name), 2)
        except PermissionError:
            raise
        except (OSError, Unreadable) as error:
            raise Unusable('owner-records/%s cannot be read: %s' % (name, error))
        if len(state) < 2 or state[:1] not in (b'0', b'1'):
            raise Unusable('owner-records/%s: the content of this holder file is not understood' % name)
        if state[:1] == b'1' and (match[1], int(match[2]), term) not in listing.term_records:
            what = 'has nothing of' if match[1] not in listing.namespaces else 'lacks the term record of'
            raise Unusable('this node served term %d of shard %s of namespace %s, but the listing %s it: '
                           'the listing is not complete, or of another bucket or prefix, or the '
                           'namespace was deleted; no verdict' % (term, match[2], match[1], what))


# ---------------------------------------------------------------------------------------------
# The rule


def counting_spans(bucket):
    """The files a reader would use (docs/durable-data-format.md section 3, rule 4).

    A file of term f does not count when a cut of a later term begins at or before its end, or a
    snapshot of a later term ends before its end. The product draws these lines only from the cuts
    on its chain and the snapshots that count (resolveBoundaries() in node/data/read-rules.c++);
    drawing them from every cut and every snapshot can only drop more files.
    """
    limits = sorted([(cut.term, cut.start - 1) for cut in bucket.cuts]
                    + [(snapshot.term, snapshot.end) for snapshot in bucket.snapshots])
    terms = [term for term, _ in limits]
    lowest_from = [0] * len(limits)
    lowest = MAX_UINT64
    for index in range(len(limits) - 1, -1, -1):
        lowest = min(lowest, limits[index][1])
        lowest_from[index] = lowest
    counting = []
    for span in bucket.spans:
        index = bisect.bisect_right(terms, span.term)
        if index == len(limits) or span.end <= lowest_from[index]:
            counting.append(span)
    return counting


def covered_through(spans):
    """The last position that the spans cover from 1 on without a gap."""
    reached = 0
    for span in sorted(spans):
        if span.start > reached + 1:
            break
        reached = max(reached, span.end)
    return reached


def duplicate_cut_terms(cuts):
    """Terms with two different cuts: the product's reader fails on them (DUPLICATE_CUT)."""
    names = collections.defaultdict(set)
    for cut in cuts:
        names[cut.term].add(cut)
    return sorted(term for term in names if len(names[term]) > 1)


def judge(root, files, recovery, database, term, listing, names):
    """Every reason not to touch the stream; none means COVERED."""
    handed_out = max(recovery.exposed, recovery.published)
    shard = shard_of(database.object)
    bucket = listing.databases.get(database, BucketDatabase())
    later = sorted(cut for cut in bucket.cuts if cut.term > term)
    counting = counting_spans(bucket)
    reach = covered_through(counting)
    # The files that the verdict rests on: every later cut, and every file that counts for 1 to L.
    used = later + [span for span in counting if span.start <= handed_out]
    # Where the listing fails a check about itself, nothing else that it shows is worth an
    # advice: "nothing to do" or "leave the files" beside "take new listings" would contradict it.
    later_snapshot = any(snapshot.term > term for snapshot in bucket.snapshots)
    about_the_listing = listing_reasons(listing, database.namespace, shard, term, {file.term for file in used})
    if not later_snapshot:
        # With a snapshot of a later term a named cut may be gone by right; see named_cuts().
        about_the_listing.extend(missing_named_cut_reasons(bucket.cuts, later, term))
    if about_the_listing:
        return Verdict(about_the_listing, reach, later)
    reasons = []
    held = holder_name(database.namespace, shard, term)
    if held in names:
        # A node that takes a shard again after a term that it served alone needs a journal of
        # that term ("no owner journal for this term", FrozenOwnerIndex in owner-inventory.c++).
        reasons.append(reason('this node is recorded as the holder of that term (%s): it served the term alone '
                              'and needs this journal when it takes the shard again' % held,
                              'leave the files', '; '))
    if listing.newest_term[(database.namespace, shard)] <= term:
        reasons.append(reason('term %d is the newest term of shard %d: no other node has taken the shard since'
                              % (term, shard), 'this node can still serve it, nothing to do', '; '))
    if files.others:
        reasons.append(reason('other files of the same stream (%s)' % ', '.join(files.others[:3]), ASK))
    if handed_out < 1:
        reasons.append(reason('nothing was handed out, but there are records', ASK))
    elif not recovery.registered:
        reasons.append(reason('commits were handed out, but the stream is not registered', ASK))
    reasons.extend(cut_reasons(bucket.cuts, later, recovery, term))
    # A cut that a snapshot covers may be removed from the bucket (upload-pruning.c++). After a
    # snapshot of a later term the oldest later cut that is still listed need not be the first one
    # that was written, and the rule above would be read from the wrong cut.
    if later_snapshot:
        reasons.append(reason('the bucket has a snapshot of a later term',
                              'a 0.7.3 node settles such a stream by itself; if it still refuses, do not move it'))
    if reach < handed_out:
        reasons.append(reason('the usable files of the bucket cover 1 to %d only: the bucket does not hold all '
                              'of this stream' % reach, 'leave the files', '; '))
    # The product writes no empty log, snapshot or cut (a cut holds the format number,
    # createCutOnce() in node/data/bucket-open.h). The names say nothing about an empty file.
    empty = sorted(file.name for file in used if file.size == 0)
    if empty:
        reasons.append(reason('empty file %s in the bucket' % empty[0], ASK))
    reasons.extend(record_reasons(files.records, recovery))
    if bucket.unknown:
        reasons.append(reason('unknown files in the bucket (%s)' % ', '.join(bucket.unknown[:3]), ASK))
    if bucket.deletions:
        reasons.append(reason('the bucket has a deletion mark or request of this database (%s)'
                              % bucket.deletions[0], ASK))
    for number in sorted(files.records):
        problem = record_problem(root, files.records[number], database, term, shard, number)
        if problem:
            reasons.append(reason(problem, ASK))
            break
    return Verdict(reasons, reach, later)


def one_record_never_handed_out(records, handed_out):
    """Whether the only record file above L, the last commit handed out, is the one at L + 1.

    That one shape is allowed and no other. The owner writes a record file and only then raises
    "exposed" (OwnerFiles::append() in node/data/owner-files.c++); confirming to the client,
    sending to a partner and uploading all wait until "exposed" is on disk. Killed in between,
    the owner leaves exactly this record: nobody was ever told about it, so it may move with the
    other files of its stream.
    """
    return [number for number in records if number > handed_out] == [handed_out + 1]


def records_above_reason(records, handed_out):
    """Why the record files above L forbid the move, or None.

    Two records above L, or one with another number than L + 1, is nothing that an owner can
    leave behind (the scan in node/data/owner-inventory.c++ refuses it too).
    """
    above = [number for number in records if number > handed_out]
    if above and not one_record_never_handed_out(records, handed_out):
        return reason('there are records up to %d: more than the one record that an owner can leave above %d'
                      % (max(above), handed_out), ASK, '; ')
    return None


def record_reasons(records, recovery):
    """The reasons that the record files of a stream give: too many, or some missing."""
    reasons = []
    last = max(records, default=0)
    above = records_above_reason(records, max(recovery.exposed, recovery.published))
    if above:
        reasons.append(above)
    missing = first_missing_record(records, recovery)
    if missing:
        node_says = NODE_SAYS_GAP if last > missing else NODE_SAYS_NO_TAIL
        reasons.append(reason('record %d is missing (a node says at its start: %s)' % (missing, node_says), PUT_BACK))
    return reasons


def first_missing_record(records, recovery):
    """The first position after published without its record file, up to exposed, or None.

    The product keeps every record from published + 1 to exposed and refuses to start otherwise
    (the scan in node/data/owner-inventory.c++); a hole means somebody moved a part of the stream.
    """
    expected = recovery.published + 1
    for number in sorted(records):
        if number < expected:
            continue
        if number > expected:
            return expected
        expected += 1
    return expected if expected <= recovery.exposed else None


def listing_reasons(listing, namespace, shard, term, used_terms):
    """What the listing lacks for a verdict on this stream: reasons about the listing itself.

    The shard number is computed, not read from the bucket: the listing has to confirm it. The
    term record of exactly this term must be listed for the computed shard. A missing record
    means a wrong shard number or an incomplete listing, never "no later term". "objects/" sorts
    before "shards/", so these records also show that a recursive listing went on past the
    objects of the namespace. The same holds for every term whose files the verdict uses: a term
    record is created before the term's first file and stays as long as the namespace, so a file
    without it shows that lines are missing.
    """
    if namespace not in listing.namespaces:
        return [reason('the listings have no key of the namespace of this stream: the namespace was deleted, or '
                       'this is not its bucket', ASK, '; ')]
    highest = listing.highest_shard.get(namespace, 0)
    if highest >= SHARDS_PER_NAMESPACE:
        return [reason('the listing has shard %d of this namespace: it does not have %d shards and this script '
                       'does not fit it' % (highest, SHARDS_PER_NAMESPACE), ASK, '; ')]
    if (namespace, shard, term) not in listing.term_records:
        return [reason('the term record of term %d of shard %d is not in the listing' % (term, shard), NEW_LISTINGS)]
    unproved = sorted(used for used in used_terms - {term} if (namespace, shard, used) not in listing.term_records)
    if unproved:
        return [reason('the listing has files of term %d of this database but not the term record of that term'
                       % unproved[0], NEW_LISTINGS)]
    return []


def named_cuts(cuts, later, term):
    """For every later cut that names a cut of a term after this stream's: (the cut, the begins
    of the listed cuts of the named term).

    The third field of a cut's name is the term of its predecessor: the highest-term cut that
    counted in its owner's listing and began BEFORE the new cut, zeros if there was none
    (node/data/open-boundary.h; docs/durable-data-format.md section 6.5). A cut on a chain is
    removed only once a snapshot of its term or a later one covers it. So where a later cut names
    a term after this stream's, that cut began earlier and is still there, or a snapshot of a
    later term is, which is refused anyway: if the listing shows neither, lines are missing.
    A named cut of this stream's term or an older one is not required: a snapshot that is no
    reason to refuse may have replaced it.
    """
    begins = collections.defaultdict(list)
    for cut in cuts:
        begins[cut.term].append(cut.start)
    return [(cut, begins.get(cut.previous, [])) for cut in later if cut.previous > term]


def missing_named_cut_reasons(cuts, later, term):
    """A reason about the listing itself: it lacks a cut that a later cut names."""
    for cut, begins in named_cuts(cuts, later, term):
        if not begins:
            return [reason('the listing lacks the cut of term %d that the cut of term %d names'
                           % (cut.previous, cut.term), NEW_LISTINGS)]
    return []


def cut_reasons(cuts, later, recovery, term):
    """The oldest later owner must have begun exactly after L, the last commit handed out, and
    no later owner at or before L."""
    if not later:
        return [reason('the bucket has no cut of a later term: no other node has opened this database since',
                       'this node can still open it itself, nothing to do', '; ')]
    reasons = []
    handed_out = max(recovery.exposed, recovery.published)
    oldest_starts = {cut.start for cut in later if cut.term == later[0].term}
    earliest = min(later, key=lambda cut: cut.start)
    # The commits that only this node may hold: from that cut's begin on, but only those that the
    # node has not itself seen in the bucket.
    first_held = max(earliest.start, recovery.published + 1)
    if earliest.start <= handed_out and first_held <= handed_out:
        # That owner began without the commits from its begin to L, if a reader selects its cut.
        reasons.append(reason(COMMITS_MAY_BE_MISSING % (first_held, handed_out, earliest.term, earliest.start),
                              LEAVE_AND_REPORT, '; '))
    elif earliest.start <= handed_out:
        reasons.append(reason('the cut of term %d begins at %d, at or before commit %d that this node saw in the '
                              'bucket' % (earliest.term, earliest.start, handed_out), ASK))
    elif oldest_starts != {handed_out + 1}:
        reasons.append(reason('the oldest later cut (term %d) begins at %d, not at %d'
                              % (later[0].term, later[0].start, handed_out + 1), ASK))
    duplicates = duplicate_cut_terms(cuts)
    if duplicates:
        reasons.append(reason('the bucket has two different cuts of term %d' % duplicates[0], ASK))
    for cut, begins in named_cuts(cuts, later, term):
        if begins and max(begins) >= cut.start:
            reasons.append(reason('the cut of term %d does not begin before the cut of term %d that names it'
                                  % (cut.previous, cut.term), ASK))
            break
    return reasons


# ---------------------------------------------------------------------------------------------
# The report


def stream_line(verdict, files, recovery, database, term):
    """The line of the report for one judged stream."""
    last = max(files.records, default=0)
    handed_out = max(recovery.exposed, recovery.published)
    later = verdict.later_cuts
    one_more = one_record_never_handed_out(files.records, handed_out)
    remarks = '; '.join(str(each) for each in verdict.reasons)
    if one_more and not verdict.reasons:
        remarks = NEVER_HANDED_OUT % last
    return '%s | namespace %s object %s database %d term %d | %s | %d record files, last %d%s | %s%s' % (
        'DO NOT TOUCH' if verdict.reasons else 'COVERED     ',
        database.namespace, database.object, database.number, term,
        'registered %d exposed %d published %d settled %d basis %d' % recovery,
        len(files.records), last, ' (never handed out)' if one_more else '',
        'bucket: 1 to %d, oldest later cut %s' % (
            verdict.reach, 'at %d in term %d' % (later[0].start, later[0].term) if later else 'none'),
        ' | ' + remarks if remarks else '')


def stream_count(streams, misnamed):
    """How many streams the names hold, and how many files of streams (.holder files are none)."""
    files = sum(len(each.present_names(stem)) for stem, each in streams.items())
    files += sum(len(names) for names in misnamed.values())
    return len(streams) + len(misnamed), files


def names_digest(names):
    """A short digest of names, to tell whether a directory holds exactly these: every name of
    owner-records counts, the .holder files and what the script does not know too."""
    text = '\n'.join(sorted(names))
    return hashlib.sha256(text.encode('utf-8', 'surrogateescape')).hexdigest()[:12]


def move_lines(arguments, names, left):
    """The plain names of the covered streams' files, or the commands that move them: one per
    line, with full paths, under a line that says to keep them, above the command that checks
    the move, the count of what must stay and what that count does not show. left: that count,
    streams and files, and the digest of the names that must stay. The paths are the resolved
    ones of parse_arguments(): what is printed is what was inspected."""
    if arguments.mv is None or not names:
        return names
    root = os.path.join(arguments.data_directory, 'owner-records')
    target = arguments.mv
    # Across file systems a move is a copy and a delete: an interrupted copy leaves half a file
    # under the final name. The check of the finished move looks at the length of every record.
    notice = [OTHER_FILE_SYSTEM] if os.stat(target).st_dev != os.stat(root).st_dev else []
    commands = ['mv -n -- %s %s' % (shlex.quote(os.path.join(root, name)), shlex.quote(os.path.join(target, name)))
                for name in names]
    script = os.path.realpath(sys.argv[0])
    # Whoever needed root to make the list needs it for the check too.
    as_root = ['sudo'] if hasattr(os, 'geteuid') and os.geteuid() == 0 else []
    check = as_root + ['python3', script, arguments.data_directory] + arguments.listings
    check += ['--moved', target, '--left', '%d:%d:%s' % left]
    return notice + [MOVE_HEADER] + commands + [
        MOVE_CHECK + ' '.join(shlex.quote(word) for word in check),
        '# After the move owner-records must still hold %d streams (%d files).' % left[:2],
        '# And %s.' % MOVE_COMPARE]


def lies_in(path, directory):
    """Whether path is the directory or lies in it, as the file system sees it.

    Names are not compared: on a file system that ignores letter case, or through a link, two
    names lead to one directory. Every parent of path is asked whether it IS the directory.
    """
    current = os.path.realpath(path)
    while True:
        try:
            if os.path.samefile(current, directory):
                return True
        except PermissionError:
            raise
        except OSError:
            pass
        parent = os.path.dirname(current)
        if parent == current:
            return False
        current = parent


def check_outside(option, target, data_directory):
    """The directory of a move must exist outside the data directory: a file moved to another
    place inside it would still be the node's. The node's own directories count where they
    really are, also when the data directory only holds a link to them."""
    if not is_directory(target):
        raise Unusable('%s: %s is not an existing directory' % (option, target))
    places = [data_directory] + [os.path.join(data_directory, name) for name in NODE_DIRECTORIES]
    for place in places:
        if lies_in(target, place):
            raise Unusable('%s: %s is inside the data directory %s (in %s)' % (option, target, data_directory, place))


def check_target(target, data_directory):
    """--mv must name an EMPTY directory outside the data directory.

    "mv -n" does not replace a file that is already there, and on many systems it says nothing
    and reports success: the list would go on and split the stream. An entry of the directory
    with a destination's name can also change where a file lands. So nothing may be there.
    Another file system is allowed: a data directory that is a file system of its own has no
    other place outside it. move_lines() says what that means.
    """
    if target is None:
        return
    check_outside('--mv', target, data_directory)
    try:
        entries = os.listdir(target)
        (target + data_directory).encode()
    except PermissionError:
        raise
    except OSError as error:
        raise Unusable('--mv: cannot read %s: %s' % (target, error))
    except UnicodeEncodeError:
        raise Unusable('--mv: the names of the directories cannot be printed as they are: no commands')
    if entries:
        raise Unusable('--mv: the target directory must be empty: make a new one for this move '
                       '(%s holds %s)' % (target, some_names(sorted(entries))))


def journal_of(root, stem, files):
    """The five numbers of the stream's .recovery file, or None and what is wrong with it."""
    try:
        if not files.has_recovery:
            raise Unreadable('is missing (a node says at its start: %s): %s' % (NODE_SAYS_NO_JOURNAL, PUT_BACK))
        return read_recovery(root, stem, parse_stem(stem)[0]), None
    except Unreadable as error:
        advice = '' if str(error).endswith(PUT_BACK) else '; ' + ASK
        return None, 'its .recovery file %s%s' % (error, advice)


def read_stream(root, stem, files):
    """What the node's own files say about one stream, before the bucket is looked at:
    'bad' with its line, or 'settled', 'quiet' or 'open' with its five numbers."""
    recovery, problem = journal_of(root, stem, files)
    if problem:
        return 'bad', 'DO NOT TOUCH %s | %s | records %d' % (stem, problem, len(files.records)), None
    if recovery.settled:
        return 'settled', None, recovery
    # Everything that it wrote it has seen in the bucket, or it wrote nothing.
    if recovery.exposed <= recovery.published and max(files.records, default=0) <= recovery.published:
        return 'quiet', None, recovery
    return 'open', None, recovery


def witnesses_of(states):
    """The streams whose .recovery file says what the node saw in the bucket (check_witnesses())."""
    gone = (BASIS_FACET, BASIS_NAMESPACE, BASIS_REGISTRATION_GONE)
    witnesses = []
    for stem in sorted(states):
        recovery = states[stem][2]
        if recovery and recovery.basis not in gone:
            witnesses.append(Witness(stem, parse_stem(stem)[0], parse_stem(stem)[1], recovery))
    return witnesses


def largest_handed_out(states):
    """For every database with an open stream, the largest L of its open streams."""
    judged = {}
    for stem, (outcome, _, recovery) in states.items():
        if outcome == 'open':
            database = parse_stem(stem)[0]
            judged[database] = max(judged.get(database, 0), recovery.exposed, recovery.published)
    return judged


def judge_open_stream(root, stem, files, recovery, listing, names):
    """One open stream against the bucket: 'good' or 'bad', its line, its movable names."""
    database, term = parse_stem(stem)
    verdict = judge(root, files, recovery, database, term, listing, names)
    line = stream_line(verdict, files, recovery, database, term)
    if verdict.reasons:
        return 'bad', line, []
    return 'good', line, files.movable_names(stem)


def report(arguments):
    """The verdicts: the exit status, the lines of the report and the lines of warning."""
    root = os.path.join(arguments.data_directory, 'owner-records')
    if not is_directory(root):
        raise Unusable('no directory ' + root)
    check_target(arguments.mv, arguments.data_directory)
    try:
        names = set(os.listdir(root))
    except PermissionError:
        raise
    except OSError as error:
        raise Unusable('cannot read %s: %s' % (root, error))
    refuse_old_names(names, root)
    streams, misnamed, holders = group_names(names)
    states = {stem: read_stream(root, stem, streams[stem]) for stem in streams}
    first, listing = read_listings(arguments.listings, wanted_of(streams, holders))
    for path, each in zip(arguments.listings, (first, listing)):
        check_listing(path, each, root, holders, witnesses_of(states))
    check_same(first, listing, largest_handed_out(states))
    carry_shard_numbers(first, listing)
    counts = collections.Counter()
    verdict_lines = []
    movable = []
    for stem in sorted(set(streams) | set(misnamed)):
        if stem in misnamed:
            outcome = 'bad'
            records = [name for name in misnamed[stem] if name.endswith('.commit')]
            line = 'DO NOT TOUCH %s | name not understood: %s | records %d' % (stem, ASK, len(records))
            names_to_move = []
        elif states[stem][0] == 'open':
            recovery = states[stem][2]
            outcome, line, names_to_move = judge_open_stream(root, stem, streams[stem], recovery, listing, names)
        else:
            outcome, line = states[stem][:2]
            names_to_move = []
        counts[outcome] += 1
        if line:
            verdict_lines.append(line)
        movable.extend(names_to_move)
    names_only = arguments.files or arguments.mv is not None
    if names_only:
        before = stream_count(streams, misnamed)
        left = (before[0] - counts['good'], before[1] - len(movable), names_digest(names - set(movable)))
        verdict_lines = move_lines(arguments, movable, left)
    else:
        verdict_lines.append('%d streams with nothing open, %d settled, %d COVERED, %d DO NOT TOUCH'
                             % (counts['quiet'], counts['settled'], counts['good'], counts['bad']))
    warnings = []
    if counts['bad']:
        # With --files or --mv the output is the list and nothing else: the warning goes beside it.
        warning = 'Streams marked DO NOT TOUCH: %d. %s' % (counts['bad'], DO_NOT_MOVE)
        (warnings if names_only else verdict_lines).append(warning)
    return (1 if counts['bad'] else 0), verdict_lines, warnings


# ---------------------------------------------------------------------------------------------
# The check of a finished move


def some_names(names):
    """A few names of a list and how many more there are."""
    shown = ', '.join(names[:3])
    return shown if len(names) <= 3 else '%s and %d more' % (shown, len(names) - 3)


def is_regular_file(path):
    try:
        return stat.S_ISREG(os.lstat(path).st_mode)
    except PermissionError:
        raise
    except OSError:
        return False


def moved_stream_problem(target, stem, moved, left):
    """Why the stream is not completely in the target directory, or None.

    moved: its files in the target directory; left: its files still in owner-records, or None.
    """
    in_target = 'in %s: %s' % (target, some_names(moved.present_names(stem)))
    if left is not None:
        return 'still in owner-records: %s; %s; move the rest or put these back' % (
            some_names(left.present_names(stem)), in_target)
    recovery, problem = journal_of(target, stem, moved)
    if not moved.has_recovery:
        return 'its .recovery file is in neither directory; %s; %s' % (in_target, ASK)
    if problem:
        return '%s; %s' % (problem, in_target)
    missing = first_missing_record(moved.records, recovery)
    if missing:
        return 'record %d is in neither directory; %s; %s' % (missing, in_target, ASK)
    return None


def not_covered_reason(target, stem, moved, state, listing, names):
    """Why a stream that is completely in the target directory should not be there, or None.

    It is judged from its files in the target directory by the rule of the main mode, judge(),
    with the listing and with the names in owner-records, where the .holder files stayed. A
    stream that the main mode never judges was on no list.
    """
    outcome, _, recovery = state
    if outcome == 'settled':
        return 'it is settled: its .recovery file is a decision of the node and must stay'
    if outcome == 'quiet':
        return 'nothing of it was open: no list names such a stream'
    database, term = parse_stem(stem)
    # The cause without the advice of the main mode: here the advice is to put the files back.
    return '; '.join(each.cause for each in judge(target, moved, recovery, database, term, listing, names).reasons)


def read_at_start(recovery, records):
    """The records of a stream that the scan at a node's start reads, or what it stops at.

    scan() in node/data/owner-inventory.c++. A stream settled as superseded: no record beyond
    the settlement, none is read. Settled otherwise: no record beyond the settlement, and a
    record above the last commit handed out must be BOTH the settled one and the one right
    after that commit ("n == saved.settled && n - 1 == through"); it is read. Not settled: the
    records above "published" are without a gap, at most one lies above the last commit handed
    out, none is missing up to "exposed"; all are read.
    """
    numbers = sorted(records)
    handed_out = max(recovery.exposed, recovery.published)
    beyond = [number for number in numbers if recovery.settled and number > recovery.settled]
    if beyond:
        return [], 'record %d lies beyond the settlement of the stream at %d' % (beyond[0], recovery.settled)
    if recovery.basis == BASIS_SUPERSEDED:
        return [], None
    if recovery.settled:
        above = [number for number in numbers if number > handed_out]
        if above and (above != [handed_out + 1] or recovery.settled != handed_out + 1):
            return [], ('record %d lies above commit %d and is not the one record that a stream settled at %d '
                        'may keep there (a node says at its start: %s)'
                        % (above[0], handed_out, recovery.settled, NODE_SAYS_NO_ADMISSION))
        return above, None
    above = [number for number in numbers if number > recovery.published]
    if above and not recovery.registered:
        return [], 'records above "published" in a stream that is not registered'
    return above, '; '.join(str(each) for each in record_reasons(records, recovery)) or None


def node_start_problem(root, stem, files):
    """What a node would stop at in this stream as it lies in owner-records, or None.

    The numbers of its records against its .recovery file, and of every record that the scan at
    the start reads the names and numbers in its header and its length (journal::read()). The
    content of a record and its link to the record before are not checked here.
    """
    if not files.has_recovery and not files.records:
        return None
    recovery, problem = journal_of(root, stem, files)
    if problem:
        return problem
    read, problem = read_at_start(recovery, files.records)
    if problem:
        return problem
    database, term = parse_stem(stem)
    for number in read:
        problem = record_problem(root, files.records[number], database, term, shard_of(database.object), number)
        if problem:
            return problem
    return None


def names_that_a_node_rejects(names):
    """The names in owner-records that the scan at a node's start reads and does not accept.

    It reads every name that ends in .recovery or .commit (scan() and identify() in
    node/data/owner-inventory.c++) and stops at one that is not the journal or a record of a
    stream, with a canonical stem and a canonical number.
    """
    rejected = []
    for name in sorted(names):
        if not name.endswith(('.recovery', '.commit')):
            continue
        match = STEM_PREFIX.fullmatch(name)
        is_stream_file = match and parse_stem(match[1]) and (match[6] == '.recovery' or record_number(match[6]))
        if not is_stream_file:
            rejected.append(name)
    return rejected


def state_where_the_journal_is(root, target, stem, left, moved):
    """read_stream() of a stream of which the two directories may each hold a part."""
    if moved and (moved.has_recovery or not left):
        return read_stream(target, stem, moved)
    return read_stream(root, stem, left)


def check_move(arguments):
    """--moved: verify a finished move: the exit status, the lines of the report and no warnings.

    It reads the names in the two directories, the files of the streams and the two listings.
    """
    target = arguments.moved
    root = os.path.join(arguments.data_directory, 'owner-records')
    if not is_directory(root):
        raise Unusable('no directory ' + root)
    check_outside('--moved', target, arguments.data_directory)
    try:
        moved_names = sorted(os.listdir(target))
        left_names = set(os.listdir(root))
    except PermissionError:
        raise
    except OSError as error:
        raise Unusable('cannot read a directory: %s' % error)
    refuse_old_names(left_names, root)
    refuse_old_names(moved_names, target)
    if not moved_names:
        raise Unusable('--moved: %s is empty: nothing was moved to it; is it the directory of the move?' % target)
    moved_streams = group_names(moved_names)[0]
    left_streams, left_misnamed, holders = group_names(left_names)
    stems = sorted(set(moved_streams) | set(left_streams))
    states = {stem: state_where_the_journal_is(root, target, stem, left_streams.get(stem), moved_streams.get(stem))
              for stem in stems}
    # The listings are held to what the node saw as in the main mode, with all its streams.
    first, listing = read_listings(arguments.listings, wanted_of(stems, holders))
    for path, each in zip(arguments.listings, (first, listing)):
        check_listing(path, each, root, holders, witnesses_of(states))
    check_same(first, listing, largest_handed_out(states))
    carry_shard_numbers(first, listing)
    lines = []
    counts = collections.Counter()
    for stem in sorted(moved_streams):
        moved = moved_streams[stem]
        names_in_target = some_names(moved.present_names(stem))
        problem = moved_stream_problem(target, stem, moved, left_streams.get(stem))
        cause = None if problem else not_covered_reason(target, stem, moved, states[stem], listing, left_names)
        if problem:
            counts['in part'] += 1
            lines.append('MOVED IN PART: %s: %s' % (stem, problem))
        elif cause:
            counts['not covered'] += 1
            lines.append('MOVED BUT NOT COVERED: put these files back: %s; %s: %s' % (names_in_target, stem, cause))
        else:
            counts['complete'] += 1
            lines.append('moved completely and covered: %s (%d files)' % (stem, len(moved.present_names(stem))))
    for stem in sorted(set(left_streams) - set(moved_streams)):
        problem = node_start_problem(root, stem, left_streams[stem])
        counts['broken' if problem else 'nothing found'] += 1
        if problem:
            lines.append('BROKEN IN owner-records: the node will not start: %s: %s' % (stem, problem))
    for name in names_that_a_node_rejects(left_names):
        counts['broken'] += 1
        lines.append('BROKEN IN owner-records: the node will not start: it does not accept the name %s' % name)
    stream_names = set()
    for stem, moved in moved_streams.items():
        stream_names.update(moved.movable_names(stem) if moved.has_recovery else moved.records.values())
    for name in moved_names:
        if name not in stream_names or not is_regular_file(os.path.join(target, name)):
            counts['foreign'] += 1
            lines.append('NOT A FILE OF A STREAM: %s in %s: %s' % (name, target, ASK))
    found = stream_count(left_streams, left_misnamed)
    holds = 'owner-records holds %d streams (%d files)' % found
    if arguments.left is None:
        lines.append('%s: compare this with the last lines of the list; files that were taken to any other place '
                     'are not seen here' % holds)
    elif found != arguments.left[:2]:
        counts['other count'] += 1
        lines.append('NOT WHAT THE LIST SAYS: %s, the list says %d streams (%d files): files of a stream were '
                     'taken to another place or brought in; find them' % ((holds,) + arguments.left[:2]))
    elif names_digest(left_names) != arguments.left[2]:
        counts['other count'] += 1
        lines.append('NOT WHAT THE LIST SAYS: %s, as many as the list says, but not with the names that were to '
                     'stay: a file that was to stay is gone and another one stayed, or a .holder file was taken '
                     'away or brought in; compare owner-records and the target directory with the list' % holds)
    else:
        lines.append('%s, with the names that the list says; %s' % (holds, MOVE_COMPARE))
    wrong = counts['in part'] + counts['not covered'] + counts['broken'] + counts['foreign'] + counts['other count']
    summary = ('%d streams moved completely and covered, %d MOVED IN PART, %d MOVED BUT NOT COVERED, %d streams '
               'in owner-records with nothing found, %d findings BROKEN there, %d other entries in %s'
               % (counts['complete'], counts['in part'], counts['not covered'], counts['nothing found'],
                  counts['broken'], counts['foreign'], target))
    lines.append(summary)
    # Never "the node will start": the content of the records and their chain are the node's to check.
    lines.append('do not start the node before this is put right' if wrong else
                 'the move is complete and right; nothing was found that would stop the node at its start')
    return (1 if wrong else 0), lines, []


def parse_arguments(argv):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('data_directory', help="the stopped node's data directory (it holds owner-records/)")
    parser.add_argument('listings', nargs='*', metavar='LISTING',
                        help='two outputs of: aws s3 ls --recursive --summarize s3://BUCKET/PREFIX/do/')
    parser.add_argument('--files', action='store_true', help='print only the file names of the covered streams')
    parser.add_argument('--mv', metavar='DIR', help='print only the commands that move them to the empty DIR')
    parser.add_argument('--moved', metavar='DIR', help='verify a finished move to DIR, with the same two listings')
    parser.add_argument('--left', metavar='N:M:D', help='with --moved: the streams, the files and the digest of '
                        'the names that owner-records must still hold, as the check command of the list has them')
    # Intermixed (python 3.7 and later): an option may stand between or after the paths, as in
    # the first version of this script.
    arguments = parser.parse_intermixed_args(argv)
    if arguments.moved is not None and (arguments.files or arguments.mv is not None):
        parser.error('--moved goes with the data directory and the two listings: no --files, no --mv')
    if arguments.left is not None:
        match = LEFT.fullmatch(arguments.left)
        if not match or arguments.moved is None:
            parser.error('--left goes with --moved and takes streams:files:digest, as the check command of the '
                         'list has them; a list with two numbers only is of an older version of this script: '
                         'make the list again')
        arguments.left = (int(match[1]), int(match[2]), match[3])
    if len(arguments.listings) != 2:
        parser.error('two listings are needed, the second taken after the first has ended (%d given): other '
                     'nodes can still write while a listing is taken, and one listing cannot show that'
                     % len(arguments.listings))
    if same_file(*arguments.listings):
        parser.error('the two listings are one and the same file: take a second listing')
    resolve_paths(arguments)
    return arguments


def resolve_paths(arguments):
    """Replace every path of the call by the place that it leads to, once.

    The script inspects these paths and prints these paths, in the commands, in the check
    command and in its messages. A path as it was typed can name another place when it is made
    absolute by its letters alone: "A/link/../node" is opened as the "node" beside the place
    that the link leads to, not as "A/node".
    """
    arguments.data_directory = os.path.realpath(arguments.data_directory)
    arguments.listings = [os.path.realpath(path) for path in arguments.listings]
    if arguments.mv is not None:
        arguments.mv = os.path.realpath(arguments.mv)
    if arguments.moved is not None:
        arguments.moved = os.path.realpath(arguments.moved)


def same_file(first, second):
    """Whether two paths lead to one file, also through a link of either kind."""
    try:
        return os.path.samefile(first, second)
    except OSError:
        return os.path.realpath(first) == os.path.realpath(second)


def write_lines(stream, lines):
    stream.write(''.join(line + '\n' for line in lines))
    stream.flush()


def main(argv=None):
    """Run, and print only a complete result: a refusal or an error in the middle prints no
    verdict at all."""
    if sys.version_info < (3, 8):
        print('this script needs Python 3.8 or later; this is Python %d.%d' % sys.version_info[:2], file=sys.stderr)
        return 2
    for stream in (sys.stdout, sys.stderr):
        # A name with bytes that are no text (a key, a file name) is printed with \x escapes.
        if hasattr(stream, 'reconfigure'):
            stream.reconfigure(errors='backslashreplace')
    arguments = parse_arguments(argv)
    try:
        if arguments.moved is not None:
            status, lines, warnings = check_move(arguments)
        else:
            status, lines, warnings = report(arguments)
        write_lines(sys.stdout, lines)
        write_lines(sys.stderr, warnings)
    except Unusable as error:
        print(error, file=sys.stderr)
        return 2
    except PermissionError as error:
        # A file that this user may not read says nothing about the node: no finding, no verdict.
        print(NO_PERMISSION % (error.filename or error), file=sys.stderr)
        return 2
    except Exception as error:  # pylint: disable=broad-except
        # Nothing printed before this line may be used: say so, and never end with status 0 or 1.
        print('internal error: %s: %s; no verdict of this run may be used' % (type(error).__name__, error),
              file=sys.stderr)
        return 2
    return status


if __name__ == '__main__':
    sys.exit(main())
