import collections
import json
import os
from pathlib import Path
import random
import statistics
import subprocess

reports = Path("reports")
variants = {"main": "unretained", "returned": "retained", "candidate": "retained"}
cpu = str(min(os.sched_getaffinity(0)))
rng = random.Random(213)
data = collections.defaultdict(list)
with (reports / "samples.jsonl").open("w") as raw:
    for pair in range(9):
        sizes = [50, 500]
        rng.shuffle(sizes)
        for tenants in sizes:
            order = list(variants)
            rng.shuffle(order)
            for variant in order:
                lines = subprocess.check_output(
                    ["taskset", "-c", cpu, f"reports/bin-{variant}", str(tenants), variants[variant]], text=True,
                ).splitlines()
                samples = [int(line) for line in lines]
                assert len(samples) == 128 and min(samples) > 0
                data[(variant, tenants)].extend(samples)
                raw.write(json.dumps({"pair": pair, "routes": tenants * 20, "tenants": tenants,
                    "variant": variant, "retention": variants[variant], "cpu": cpu, "ns": samples}) + "\n")
summary = []
for (variant, tenants), samples in sorted(data.items(), key=lambda row: (row[0][1], row[0][0])):
    summary.append({"variant": variant, "routes": tenants * 20, "samples": len(samples),
                    "median_ns": statistics.median(samples), "p95_ns": sorted(samples)[int(len(samples) * .95) - 1]})
(reports / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
print(json.dumps(summary, indent=2))
