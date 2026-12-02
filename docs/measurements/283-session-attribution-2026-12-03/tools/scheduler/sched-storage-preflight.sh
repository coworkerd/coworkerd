#!/bin/bash
set -euo pipefail
R=/evidence
docker run --rm --privileged --pid=host --cpuset-cpus=6-9 --cpus=2 --shm-size=512m -v "$R:/evidence" cow-b/283-profiler sh -ec 'mkdir -p /tmp/cow283-trace; mount -t tracefs tracefs /tmp/cow283-trace; perf record -a -e sched:sched_switch -e sched:sched_wakeup --clockid mono -o /dev/shm/local.data -- sleep 2; cp /dev/shm/local.data /evidence/sched-storage-local.data; perf record -a -e sched:sched_switch -e sched:sched_wakeup --clockid mono -o /evidence/sched-storage-bind.data -- sleep 2'
python3 "$R/check-perf-records.py" "$R/sched-storage-local.data"
python3 "$R/check-perf-records.py" "$R/sched-storage-bind.data"
