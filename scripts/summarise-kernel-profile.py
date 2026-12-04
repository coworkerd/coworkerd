#!/usr/bin/env python3
"""Associate cluster strace files with node lifecycle events and the observed executables."""

import argparse
import json
from pathlib import Path
import re
import subprocess
import sys
import tempfile

from kernel_artifacts import PROFILED, ROOT, sha256

PROCESS_CLASSES = {"ordinary", "quarantine", "durable"}


def check_protection_key_coverage(processes):
    required = {(role, phase) for role in PROCESS_CLASSES for phase in ("startup", "steady")}
    seen = {
        (process["processClass"], "startup" if phase == "startup" else "steady")
        for process in processes
        for phase, calls in process["counts"].items()
        if calls.get("pkey_mprotect")
    }
    missing = sorted(required - seen)
    if missing:
        detail = ", ".join(f"{role} {phase}" for role, phase in missing)
        raise ValueError(f"x86-64 profile did not observe pkey_mprotect for {detail}. "
                         "Profile on a host with usable memory protection keys.")


def summarise(profile_root, kernel, output, *, require_protection_keys=False):
    windows = json.loads((profile_root / "windows.json").read_text())
    if not windows:
        raise ValueError("no cluster profiling workloads ran")
    output.mkdir(parents=True)
    for program in PROFILED:
        digest = sha256(kernel / program)
        summaries = 0
        processes = []
        for node in sorted(profile_root.glob("node-*")):
            events = [dict(tag="process", **json.loads(line.removeprefix("[process] ")))
                      for line in (node / "node.log").read_text().splitlines() if line.startswith("[process] ")]
            ready = {event["pid"] for event in events if event["event"] == "ready"}
            name = f"{node.name}-{program}"
            with tempfile.TemporaryDirectory(dir=profile_root) as scratch:
                directory = Path(scratch)
                traces = directory / "traces"
                traces.mkdir()
                for trace in sorted(node.glob(f"{program}-*.trace")):
                    match = re.fullmatch(re.escape(program) + r"-([0-9]+)", trace.stem)
                    if match and int(match[1]) in ready:
                        (traces / f"workerd-{match[1]}.trace").symlink_to(trace.resolve())
                traced = {int(trace.stem.split("-")[1]) for trace in traces.iterdir()}
                if traced != ready:
                    raise ValueError(f"{name} has no trace for ready PIDs {sorted(ready - traced)}")
                record = directory / "profile.json"
                record.write_text(json.dumps({"run": name, "windows": windows, "processLines": events,
                                              "binaries": {"workerd": digest},
                                              "traceLauncher": "/opt/coworkerd/bin/coworkerd-launcher",
                                              "traceProgram": f"/opt/coworkerd/bin/{program}"}))
                summary = output / f"{name}.json"
                subprocess.run([sys.executable, str(ROOT / "scripts/syscall-summarise.py"),
                                str(directory), str(record), str(summary)], check=True)
            data = json.loads(summary.read_text())
            missing = [entry["pid"] for entry in data["processes"] if not entry["counts"].get("startup")]
            if missing:
                raise ValueError(f"{name} has no payload startup evidence for PIDs {missing}")
            classes = {entry["processClass"] for entry in data["processes"]}
            if classes != PROCESS_CLASSES:
                raise ValueError(f"{name} has startup evidence for {sorted(classes)}")
            totals = data["totals"]
            if not totals.get("startup") or not any(counts for phase, counts in totals.items() if phase != "startup"):
                raise ValueError(f"{name} has no startup or steady-state syscall evidence")
            summaries += 1
            if require_protection_keys:
                processes.extend(data["processes"])
        if not summaries:
            raise ValueError(f"no startup and steady-state syscall evidence for {program}")
        if require_protection_keys:
            check_protection_key_coverage(processes)
            print(f"{program}: observed pkey_mprotect in startup and steady for all process classes")
        print(f"{program}: {summaries} profile summaries for SHA-256 {digest}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile_root", type=Path)
    parser.add_argument("kernel", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--require-protection-keys", action="store_true")
    summarise(**vars(parser.parse_args()))
