# Check a 0.7.2 node before restarting it

This guide is for a node that stops at startup with `unsettled prior usage mutation`.
Once 0.7.3 is available, start the node with that version and it will settle the intent automatically.
Only nodes that must stay on 0.7.2 need the steps below.

**Read the last line of `usage-writer` twice, five seconds apart.** Run
these commands from the release's Compose directory for each running node
in turn. Use the same project and environment as at startup.

```sh
docker compose exec -T node-1 tail -n 2 usage-writer
sleep 5
docker compose exec -T node-1 tail -n 2 usage-writer
```

On a host, run `tail -n 2 usage-writer` in the node's `stackDirectory`.
A final `clean` means no outstanding request at that instant. A key
preceded by `PUT` or `DELETE` can be an ordinary write. If the same pair
persists beyond the request timeout, check whether the latest usage
revision still advances under traffic. A node can stay ready and serve
requests after it stops publishing usage. Restarting 0.7.2 with a pending
intent fails before readiness with `unsettled prior usage mutation`.
An earlier clean check cannot predict a fault during the final flush.

## Recover while staying on 0.7.2

Use this only for a valid format-2 journal in its original directory.
Never remove `usage-writer`, change `usage-writer.lock` or run two writers
with the same node ID. If upgrading to a version with automatic recovery,
leave the journal intact and follow the [upgrade procedure](install.md#9-upgrades-and-draining).

1. Take the node out of traffic and stop it. Disable any external supervisor
   that might restart it. Wait ten minutes after it stops. This assumes the
   store and any proxies finish or discard old requests within ten minutes.
   If your infrastructure can queue writes longer, wait beyond that bound.
   The 0.7.2 recovery depends on this assumption.

```sh
docker compose stop node-1
sleep 600
docker compose run --rm --no-deps -T --entrypoint tail node-1 -n 2 usage-writer
```

2. If the last line is `clean`, skip to step 4. Otherwise record the method
   and the entire key. Check the exact object in the bucket. A PUT may be
   absent. A DELETE may have left a predecessor beside its successor.
   Check the greatest revision for that tenant and hour, or the greatest
   retention marker for a retention operation. Leave bucket objects alone.
   If there is a read error, a missing successor for a retained row being
   deleted, or an unexplained gap, investigate before continuing.
3. Save the following as `settle.sh` outside the node directory. It checks
   the journal checksum, cluster, generation binding and exact intent, saves
   `usage-writer.backup`, then atomically replaces the intent with `clean`.
   An existing backup or a failed check stops the script. Investigate a
   failure before restarting.

```bash
set -euo pipefail
umask 077
file=usage-writer
[[ -f $file && ! -L $file && -f $file.lock && ! -L $file.lock ]]
exec 9< "$file.lock"
flock -n 9
mapfile -t fields < "$file"
[[ ${#fields[@]} == 9 && ${fields[1]} == usage-v1 && ${fields[5]} == fresh ]]
[[ ${fields[2]} == '{"format":2,"clusterId":"'"$(cat cluster-id)"'"}' ]]
[[ ${fields[3]} == "$1" && ${fields[6]} =~ ^[0-9a-f]{64}$ ]]
[[ ${fields[7]} == "$2" && ( $2 == PUT || $2 == DELETE ) ]]
[[ ${fields[8]} == "$3" && ( $3 == nodes/"$1"/usage-rows/* || $3 == nodes/"$1"/usage-retention/* ) ]]
digest() { sha256sum | cut -d' ' -f1; }
header() { sed -n '2,6p' "$file"; }
clean() { header; echo clean; }
[[ $(tail -n +2 "$file" | digest) == "${fields[0]}" ]]
[[ $(header | digest) == "$(cat "$file.lock")" ]]
(set -C; cat "$file" > "$file.backup")
sync -f .
temp=$(mktemp ./usage-writer.XXXXXXXX)
{ clean | digest; clean; } > "$temp"
sync "$temp"
mv -T "$temp" "$file"
sync -f .
tail -n 1 "$file"
```

Set the node ID, method and key to the values checked above. For example,
for a retention marker on `node-1` the command looks like this.

```sh
docker compose run --rm --no-deps -T --entrypoint bash node-1 \
  -s -- node-1 PUT nodes/node-1/usage-retention/2026-11-21T22 < settle.sh
```

For a Linux host installation run `bash /path/to/settle.sh "$nodeId" "$method" "$key"`
from the stopped node's directory as the node user. The script uses Bash,
GNU coreutils and `flock`. Verify it exits successfully and prints `clean`.

4. Start the same node with the same configuration. Allow for the normal
   membership wait after a crash. Wait for HTTP 200 from the readiness
   endpoint before returning it to traffic. The example uses the default port.

```bash
docker compose start node-1
for attempt in {1..40}; do
  if curl -fsS http://127.0.0.1:18080/__coworkerd/ready; then break; fi
  sleep 1
done
docker compose exec -T node-1 tail -n 2 usage-writer
```

If readiness did not return 200, check the node logs and keep traffic off.
Otherwise send one Worker request, wait a flush interval and read the latest row again.
Check the journal between writes.

## Automatic recovery in 0.7.3

Only usage publication and cleanup wait. A valid pending intent does not
delay startup or serving. The node logs `usage mutation pending` and
`usage mutation settled`. It limits each usage mutation to 35 seconds,
including retries, then waits 75 seconds after an unclear result or on
finding an old intent. It assumes the store normally finishes requests
within this wait. A failed read keeps the intent for another check.

The writer reads the exact key and retention bound under the node lock.
In the running process it retries the same counts. After a crash, if a PUT
is still missing it conditionally creates the same revision with the last
confirmed counts (zero for the first revision) and reads the winner.
A delayed PUT cannot overwrite that revision. An older revision that
reappears after pruning does not change the total. A delayed DELETE can
only remove an expired or superseded object.

An abnormal exit can lose up to one flush interval of unpublished usage
(normally one minute). Longer outages can leave more unsaved. The old
journal records the method and key but contains no counts to reconstruct.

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

In a separate Compose test with the 0.7.2 release binaries and SeaweedFS
4.48, a proxy returned 503 after the store accepted the retention PUT for
`2026-11-21T22`. Both checks showed that key. After 667 seconds stopped,
the script printed `clean`. The same node became ready and served the
example Worker. The UTC hour had changed. After one minute the bucket
held the next retention marker (`2026-11-21T23`) and revision 1 for the
new hour with `requests` equal to `"1"`. The journal ended in `clean`.
