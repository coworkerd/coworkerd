#!/usr/bin/env python3
"""Check out the pinned workerd source or verify the product pin against the fork."""

import argparse
from pathlib import Path
import subprocess
import tempfile

from kernel_artifacts import ROOT, WORKERD_REPO, checkout_identity, fork_default_tree, git, is_commit, pins


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("pin", "checkout", "verify-pin", "default-tree"))
    parser.add_argument("--source", type=Path, default=ROOT, help="product checkout containing the pin")
    parser.add_argument("--checkout", type=Path, default=Path("workerd"))
    parser.add_argument("--commit", help="full fork commit to check out or look up")
    args = parser.parse_args()
    try:
        if args.action == "pin":
            print(pins(args.source)["workerdCommit"])
        elif args.action == "verify-pin":
            pin = pins(args.source)
            tree = fork_default_tree(pin["workerdCommit"])
            if tree != pin["workerdTree"]:
                raise ValueError(f"pinned workerd tree differs from the fork tree {tree}")
            print(f"workerd {pin['workerdCommit']} (tree {tree}) is in the fork's default branch history")
        elif args.action == "default-tree":
            print(fork_default_tree(args.commit))
        else:
            pin = pins(args.source) if args.commit is None else None
            commit = pin["workerdCommit"] if pin is not None else args.commit
            if not is_commit(commit):
                raise ValueError("expected a full lowercase workerd commit SHA")
            if args.checkout.exists() or args.checkout.is_symlink():
                raise ValueError(f"{args.checkout} already exists")
            with tempfile.TemporaryDirectory(prefix=".workerd-", dir=args.checkout.parent) as scratch:
                git(scratch, "init", "--quiet")
                git(scratch, "remote", "add", "origin", WORKERD_REPO)
                git(scratch, "fetch", "--quiet", "--no-tags", "--depth=1", "origin", commit)
                git(scratch, "checkout", "--quiet", "--detach", "FETCH_HEAD")
                identity = checkout_identity(scratch, commit)
                if pin is not None and identity["workerdTree"] != pin["workerdTree"]:
                    raise ValueError("the workerd checkout does not match the pinned tree")
                Path(scratch).rename(args.checkout)
    except (OSError, ValueError, KeyError, TypeError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"workerd-source: {error}\n")


if __name__ == "__main__":
    main()
