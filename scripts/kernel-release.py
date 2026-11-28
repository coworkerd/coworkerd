#!/usr/bin/env python3
"""Verify hosted kernel outputs, unpacking only the known archive members."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile

from kernel_artifacts import (
    ALLOWLIST, ARCHITECTURES, PROFILED, archive_name, check_allowlist, check_install,
    hosted_release_tag, is_commit, json_text, metadata, release_tag, run_identity, sha256, unpack,
)


def verify(path, directory, arch, expected):
    with tarfile.open(path, mode="r|gz") as archive:
        raw, files = metadata(archive, {**expected, "architecture": arch})
        unpack(archive, directory, raw)
    record = json.loads(raw)
    check_install(directory, raw, files, arch)
    allowlist = directory / "allowlist"
    summary = json.loads((allowlist / ALLOWLIST[0]).read_text())
    # An archive built while the node still started the upstream binary names and profiles both.
    digests = {files[name] for name in PROFILED}
    observed = {profile["workerdSha256"] for profile in summary["profiles"]}
    if not digests <= observed or not digests <= set(summary["workerd"]["sha256s"]):
        raise ValueError(f"{path.name}: syscall profiles must cover the threaded executable")
    check_allowlist(allowlist, files[PROFILED[0]], arch)
    return record


def bundle(args, expected, run):
    checksums = []
    with tempfile.TemporaryDirectory(prefix="kernel-release-") as scratch:
        for arch in sorted(ARCHITECTURES):
            name = archive_name(arch)
            archive = args.directory / name
            verify(archive, Path(scratch) / arch, arch, expected)
            checksums.append(f"{sha256(archive)}  {name}\n")
    sums = args.directory / "SHA256SUMS"
    content = "".join(checksums)
    if args.mode == "assemble":
        sums.write_text(content)
    elif sums.read_text() != content:
        raise ValueError("SHA256SUMS does not match both kernel archives")

    tag = hosted_release_tag(args.workerd_commit, run)
    lines = ["### Verified Linux kernel archives", "",
             f"Coworkerd source `{args.commit}`", "",
             f"Workerd fork commit `{args.workerd_commit}` · tree `{args.workerd_tree}`", "",
             f"[Run {run['runId']}, attempt {run['runAttempt']}]({run['url']}) · Pre-release tag `{tag}`",
             "", "```text", content.rstrip(), "```", ""]
    report = "\n".join(lines)
    print(report)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as output:
            output.write(report + "\n")
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a") as output:
            print(f"tag={tag}", file=output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("unpack", "assemble", "verify"))
    parser.add_argument("directory", type=Path, help="directory containing kernel archives")
    parser.add_argument("--commit", required=True, help="full product source SHA")
    parser.add_argument("--workerd-commit", required=True)
    parser.add_argument("--workerd-tree", required=True)
    parser.add_argument("--run-id", default=os.environ.get("GITHUB_RUN_ID"))
    parser.add_argument("--attempt", default=os.environ.get("GITHUB_RUN_ATTEMPT"))
    parser.add_argument("--workflow-commit", default=os.environ.get("GITHUB_WORKFLOW_SHA"))
    parser.add_argument("--repository", default=os.environ.get("GITHUB_REPOSITORY"))
    parser.add_argument("--arch", choices=ARCHITECTURES)
    parser.add_argument("--destination", type=Path)
    args = parser.parse_args()
    if not all(map(is_commit, (args.commit, args.workerd_commit, args.workerd_tree))):
        parser.error("source commits and tree must be full lowercase Git object IDs")
    try:
        run = run_identity(args.repository or "", args.run_id or "", args.attempt or "", args.workflow_commit or "")
        expected = {"githubActions": run, "coworkerdCommit": args.commit,
                    "workerdCommit": args.workerd_commit, "workerdTree": args.workerd_tree,
                    "releaseTag": release_tag(args.workerd_commit)}
        if args.mode == "unpack":
            if args.arch is None or args.destination is None:
                parser.error("unpack requires --arch and --destination")
            record = verify(args.directory / archive_name(args.arch), args.destination, args.arch, expected)
            print(json_text(record), end="")
        else:
            bundle(args, expected, run)
    except (KeyError, TypeError, ValueError, EOFError, OSError, tarfile.TarError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"kernel-release: {error}\n")


if __name__ == "__main__":
    main()
