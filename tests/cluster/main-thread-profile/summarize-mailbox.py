#!/usr/bin/env python3
"""Report paired, per-round CPU and latency changes from mailbox windows."""
import argparse
import json
from pathlib import Path
from statistics import median


def summarize(windows):
    pairs = {}
    for row in windows:
        rate = row["offeredPerSecond"]
        assert row["count"] == 4 * rate
        assert 3.99e9 < row["wallNs"] < 4.1e9
        assert row["p50Ns"] <= row["p99Ns"]
        assert len(row["cpuNs"]) == len(row["missedTicks"]) == len(row["queuePeak"]) == 3
        if row["mode"] == "queued":
            assert all(0 < depth < 4096 for depth in row["queuePeak"])
        else:
            assert row["mode"] == "local" and row["queuePeak"] == [0, 0, 0]
        cells = pairs.setdefault(rate, {}).setdefault(row["round"], {})
        assert row["mode"] not in cells
        cells[row["mode"]] = row
    assert set(pairs) == {4000, 20000, 80000}
    for rate, rounds in sorted(pairs.items()):
        assert set(rounds) == {1, 2, 3}
        controls = [rounds[i]["local"] for i in sorted(rounds)]
        candidates = [rounds[i]["queued"] for i in sorted(rounds)]
        caller_cpu = []
        owner_cpu = []
        p50_added = []
        p99_added = []
        for local, queued in zip(controls, candidates):
            assert local["count"] == queued["count"]
            differences = [(a - b) / queued["count"] / 1000
                           for a, b in zip(queued["cpuNs"], local["cpuNs"])]
            caller_cpu.append(sum(differences[:2]))
            owner_cpu.append(differences[2])
            p50_added.append((queued["p50Ns"] - local["p50Ns"]) / 1000)
            p99_added.append((queued["p99Ns"] - local["p99Ns"]) / 1000)
        yield {
            "rate": rate,
            "samplesPerMode": sum(row["count"] for row in candidates),
            "queuedCpuCores": [median(row["cpuNs"][i] / row["wallNs"] for row in candidates)
                               for i in range(3)],
            "callerAddedCpuUs": median(caller_cpu),
            "ownerAddedCpuUs": median(owner_cpu),
            "queuedP50Us": median(row["p50Ns"] for row in candidates) / 1000,
            "queuedP99Us": median(row["p99Ns"] for row in candidates) / 1000,
            "p50AddedUs": median(p50_added),
            "p99AddedUs": median(p99_added),
            "p99AddedUsByRound": p99_added,
            "peakQueue": max(max(row["queuePeak"]) for row in candidates),
            "maxMissedTicks": max(max(row["missedTicks"]) for row in controls + candidates),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("windows", type=Path)
    args = parser.parse_args()
    rows = [json.loads(line) for line in args.windows.read_text().splitlines()]
    for row in summarize(rows):
        print(json.dumps(row))


if __name__ == "__main__":
    main()
