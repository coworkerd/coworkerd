"""Run the incremental apply-and-publish timing on one Linux logical CPU."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import random
import statistics
import subprocess


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    binary = args.binary.resolve()
    output = args.output
    output.mkdir(parents=True, exist_ok=True)
    cpu = min(os.sched_getaffinity(0))
    source = subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    write_json(output / "measurement.json", {
        "source": source, "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        "system": list(os.uname()), "cpu": cpu,
    })
    rng = random.Random(95)
    samples = {1000: [], 10000: []}
    with (output / "samples.jsonl").open("w") as raw:
        for window in range(9):
            sizes = [50, 500]
            rng.shuffle(sizes)
            for tenants in sizes:
                result = subprocess.check_output(["taskset", "-c", str(cpu), binary, str(tenants)], text=True)
                ns = [int(value) for value in result.splitlines()]
                if len(ns) != 128 or min(ns) <= 0:
                    raise ValueError(f"incomplete timing window {window} at {tenants} tenants")
                routes = tenants * 20
                samples[routes].extend(ns)
                raw.write(json.dumps({"window": window, "routes": routes, "tenants": tenants, "ns": ns}) + "\n")
    summary = []
    for routes, ns in sorted(samples.items()):
        summary.append({"routes": routes, "samples": len(ns), "median_ns": statistics.median(ns),
                        "p95_ns": sorted(ns)[(95 * len(ns) + 99) // 100 - 1]})
    write_json(output / "summary.json", summary)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
