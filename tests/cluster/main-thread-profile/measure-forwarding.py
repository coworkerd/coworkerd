#!/usr/bin/env python3
"""Measure 1/2/4 isolated KJ event loops on one standard Linux host."""

import argparse
import contextlib
import json
import os
from pathlib import Path
import select
import socket
import statistics
import subprocess


HZ = os.sysconf("SC_CLK_TCK")


def cpu_ticks(stat):
    fields = stat.read_text().rsplit(")", 1)[1].split()
    return int(fields[11]) + int(fields[12])


def sample(upstream, load, forwarder):
    processes = {"upstream": upstream, "client": load}
    if forwarder:
        for thread in Path(f"/proc/{forwarder}/task").iterdir():
            name = (thread / "comm").read_text().strip()
            if name.startswith("forward-"):
                processes[name] = int(thread.name)
    ticks = {name: cpu_ticks(Path(f"/proc/{pid}/stat") if name in {"upstream", "client"}
                            else Path(f"/proc/{forwarder}/task/{pid}/stat"))
             for name, pid in processes.items()}
    host = list(map(int, Path("/proc/stat").read_text().splitlines()[0].split()[1:9]))
    cgroup = Path("/proc/self/cgroup").read_text().split("0::", 1)[1].splitlines()[0]
    cpu_stat = Path("/sys/fs/cgroup") / cgroup.lstrip("/") / "cpu.stat"
    throttled = dict(line.split() for line in cpu_stat.read_text().splitlines())
    ticks["hostBusy"] = sum(host) - host[3] - host[4]
    ticks["hostTotal"] = sum(host)
    ticks["cgroupThrottledUs"] = int(throttled.get("throttled_usec", 0))
    return ticks


@contextlib.contextmanager
def process(*command):
    child = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    try:
        yield child
    finally:
        if child.poll() is None:
            child.terminate()
        try:
            child.wait(timeout=5)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
        child.stdin.close()
        child.stdout.close()


def receive(child, timeout):
    if not select.select([child.stdout], [], [], timeout)[0]:
        raise TimeoutError(f"no response from {child.args}")
    result = child.stdout.readline().strip()
    if not result:
        raise RuntimeError(f"process stopped early: {child.args}")
    return result


def signal(child):
    child.stdin.write("\n")
    child.stdin.flush()


def measure(forwarder_binary, load_binary, threads, lanes, duration):
    with contextlib.ExitStack() as stack:
        upstream = stack.enter_context(process(load_binary, "upstream"))
        destination = receive(upstream, 10)
        forwarder = None
        if threads:
            with socket.socket() as port:
                port.bind(("127.0.0.1", 0))
                address = f"127.0.0.1:{port.getsockname()[1]}"
            forwarder = stack.enter_context(process(forwarder_binary, address, destination, str(threads)))
            assert receive(forwarder, 10) == "READY"
            destination = address
        load = stack.enter_context(process(load_binary, destination, str(lanes), f"{duration}s"))
        assert receive(load, 20) == "READY"
        forwarder_pid = forwarder.pid if forwarder else None
        before = sample(upstream.pid, load.pid, forwarder_pid)
        assert sum(name.startswith("forward-") for name in before) == threads
        signal(load)
        result = json.loads(receive(load, duration + 10))
        after = sample(upstream.pid, load.pid, forwarder_pid)
        signal(load)
        assert load.wait(timeout=5) == 0
        assert result["replies"] > 0 and result["elapsedSeconds"] < duration + 1
        return {"threads": threads, "lanes": lanes, "ticksPerSecond": HZ,
                "cpuBefore": before, "cpuAfter": after, **result}


def summaries(rows):
    for threads, lanes in sorted({(row["threads"], row["lanes"]) for row in rows}):
        cells = [row for row in rows if (row["threads"], row["lanes"]) == (threads, lanes)]
        rates = [row["replies"] / row["seconds"] for row in cells]
        used = {}
        for key in cells[0]["cpuBefore"]:
            if key in {"hostTotal", "cgroupThrottledUs"}:
                continue
            used[key] = statistics.median((row["cpuAfter"][key] - row["cpuBefore"][key])
                                          / row["ticksPerSecond"] / row["seconds"] for row in cells)
        yield {"threads": threads, "lanes": lanes, "repliesPerSecond": rates,
               "medianRate": statistics.median(rates), "medianCpuCores": used,
               "medianP99Us": statistics.median(row["p99Us"] for row in cells)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--forwarder")
    parser.add_argument("--load")
    parser.add_argument("--seconds", type=int, default=5)
    args = parser.parse_args()
    if args.forwarder and args.load:
        # Rotate the order, keeping the direct control and offered-load check on the same machine.
        cases = [(0, 128), (1, 128), (2, 128), (4, 128), (4, 256)]
        with args.output.open("x") as output:
            for round_number, shift in enumerate([0, 2, 4], 1):
                for threads, lanes in cases[shift:] + cases[:shift]:
                    row = measure(args.forwarder, args.load, threads, lanes, args.seconds)
                    row["round"] = round_number
                    print(json.dumps(row), file=output, flush=True)
    elif args.forwarder or args.load:
        parser.error("supply both binaries to run the benchmark")
    for row in summaries(list(map(json.loads, args.output.read_text().splitlines()))):
        print(json.dumps(row))


if __name__ == "__main__":
    main()
