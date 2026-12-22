# Check a 0.7.2 node before restarting it

In the node's `stackDirectory`, run `tail -n 2 usage-writer`. The last line
is normally `clean`. A key on the last line and `PUT` or `DELETE` above it mean
a request was in progress when the file was read. Check again after the
request finishes. A persistent intent can leave a running 0.7.2 node ready
but unable to publish usage. Restarting it with that intent exits before
readiness with `unsettled prior usage mutation`. Check one node at a time.
A live check cannot predict a failure during the final flush.

## Recover while staying on 0.7.2

Use this only for a valid format-2 journal on its original node. Never
delete the journal, replace the directory, or change `usage-writer.lock`.
The lock file binds the original generation to the bucket and node.

1. Take the node out of traffic, drain it if running, stop it and disable
   automatic restarts. Exclude every other writer of that node ID. Work
   as the node's user in the original directory. Save a copy of the directory
   for diagnosis. Read the last two lines again. Stop here if already clean.
2. Confirm **at the store** that the old request has completed or was
   discarded and cannot still apply. In the reproduction the store fixture
   had finished handling the request and had no deferred operations.
   A client timeout or repeated identical reads alone cannot establish this.
   If uncertain, leave the file intact and seek help from the store operator.
3. Read the exact key in the bucket. For a row, list all revisions for
   that node, tenant and hour and read the greatest. Check the row identity
   and counts. For a DELETE of a retained row verify its successor. For
   expired rows or retention markers verify the greatest retention marker
   covers the deletion. Stop on a failed read, an incomplete list or an
   unexplained gap. A missing PUT can leave only the previous revision
   (or none for revision 1). The journal contains no counts to replay.
   Do not edit bucket objects.
4. Save the following as `settle.py` outside the directory. With Python 3
   run `umask 077` and then `python3 /path/to/settle.py "$nodeId" "$method" "$key"`
   with the configured node ID and the **verified** method and key from
   the stopped node. This checks the checksum, binding and exact intent,
   saves `usage-writer.backup` and atomically replaces the intent with
   `clean`. If a check fails, investigate before continuing.

```python
import fcntl, hashlib, json, os, pathlib, re, sys, tempfile

def check(ok):
    if not ok:
        sys.exit("Unexpected journal or directory. Leave the node stopped.")

def digest(data):
    return hashlib.sha256(data).hexdigest().encode()

node, method, key = (s.encode() for s in sys.argv[1:])
journal = pathlib.Path("usage-writer")
with open("usage-writer.lock", "rb") as lock:
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    check(journal.is_file() and not journal.is_symlink())
    saved = journal.read_bytes()
    checksum, body = saved.split(b"\n", 1)
    check(checksum == digest(body))
    version, bucket, owner, generation, fresh, attempt, verb, target, end = body.split(b"\n")
    check((version, owner, fresh, verb, target, end) == (b"usage-v1", node, b"fresh", method, key, b""))
    check(method in (b"PUT", b"DELETE") and re.fullmatch(b"[0-9a-f]{64}", attempt))
    check(key.startswith((b"nodes/" + node + b"/usage-rows/", b"nodes/" + node + b"/usage-retention/")))
    check(json.loads(bucket) == {"format": 2, "clusterId": pathlib.Path("cluster-id").read_text()})
    header = body.rsplit(b"\n", 4)[0] + b"\n"
    check(lock.read() == digest(header))
    clean = header + b"clean\n"
    with open("usage-writer.backup", "xb") as backup:
        backup.write(saved)
        backup.flush()
        os.fsync(backup.fileno())
    directory = os.open(".", os.O_DIRECTORY)
    os.fsync(directory)
    with tempfile.NamedTemporaryFile(dir=".", delete=False) as temp:
        temp.write(digest(clean) + b"\n" + clean)
        temp.flush()
        os.fsync(temp.fileno())
    os.replace(temp.name, journal)
    os.fsync(directory)
    os.close(directory)
```

5. Verify `tail -n 1 usage-writer` prints `clean`. Restart the same node
   with its original configuration. Allow for the normal membership wait
   after a crash. Check `GET /__coworkerd/ready` for HTTP 200, send one
   Worker request, wait a flush interval and read the latest row again.
   Check the journal between writes before returning the node to traffic.

## Observed on the 0.7.2 Linux arm64 release

A synthetic Worker had one request in revision 2. The next flush tried
to publish two requests in revision 3 and remove revision 2. The table
shows the stored request counts after the procedure and one new request
in the same UTC hour. Each restart reached HTTP 200. The offline edit
itself left the bucket unchanged.

| Fault | Before recovery | After one new request |
| --- | --- | --- |
| PUT applied, reply 503 | r2 = 1, r3 = 2 | r2 = 1, r4 = 3 |
| DELETE skipped, reply 500 | r2 = 1, r3 = 2 | r2 = 1, r4 = 3 |
| Killed before PUT applied | r2 = 1 | r3 = 2 |
| Killed after DELETE applied | r3 = 2 | r4 = 3 |

Only the greatest revision counts. Each revision holds the full share
for that hour. A lower revision can remain until retention cleanup.
Requests served after publication stopped and charges lost with the
process before publication are absent from these totals.
