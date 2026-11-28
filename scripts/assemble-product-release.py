#!/usr/bin/env python3
"""Verify the tested architecture artifacts and assemble the draft release assets."""

import argparse
import json
from pathlib import Path
import shutil
import subprocess

from kernel_artifacts import ROOT, archive_name, pins, series_identity, sha256


def require_entries(directory, names):
    if {path.name for path in directory.iterdir()} != set(names):
        raise ValueError(f"{directory}: expected exactly {', '.join(sorted(names))}")


def assemble(version, tested, output):
    architectures = {"amd64": "linux-x86_64", "arm64": "linux-arm64"}
    require_entries(tested, [f"product-release-{arch}" for arch in architectures])
    source = subprocess.check_output(["git", "rev-parse", "--short=12", "HEAD"], cwd=ROOT, text=True).strip()
    identity, _ = series_identity()
    archives, tag = pins(identity)
    assets = []
    for arch, kernel_arch in architectures.items():
        directory = tested / f"product-release-{arch}"
        name = f"coworkerd-{version}-linux-{arch}"
        files = {"package": f"{name}.tar.gz", "image": f"{name}-image.tar.gz"}
        record_path = directory / f"{name}.json"
        require_entries(directory, [record_path.name, *files.values()])
        record = json.loads(record_path.read_text())
        if (record["version"], record["architecture"], record["source"]) != (version, arch, source):
            raise ValueError(f"{record_path}: release version, architecture or source mismatch")
        kernel = record["workerd"]
        if (kernel["releaseTag"], kernel["archiveAsset"], kernel["archiveSha256"]) != (
                tag, archive_name(kernel_arch), archives[kernel_arch]):
            raise ValueError(f"{record_path}: kernel differs from the {kernel_arch} pin")
        for key, filename in files.items():
            path = directory / filename
            digest = sha256(path)
            asset = record[key]
            if (asset["file"], asset["bytes"], asset["sha256"]) != (filename, path.stat().st_size, digest):
                raise ValueError(f"{path}: does not match its build record")
            assets.append((path, digest))
        assets.append((record_path, sha256(record_path)))

    output.mkdir()
    with (output / "SHA256SUMS").open("w") as sums:
        for path, digest in sorted(assets, key=lambda asset: asset[0].name):
            shutil.copyfile(path, output / path.name)
            print(f"{digest}  {path.name}", file=sums)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version")
    parser.add_argument("tested", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    try:
        assemble(args.version, args.tested, args.output)
    except (OSError, ValueError, KeyError, TypeError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"{error}\n")
