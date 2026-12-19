#!/usr/bin/env python3
"""Verify the tested architecture artifacts and assemble the draft release assets.

The image archives stay artifacts of the release workflow run: the draft gets the packages, the records and SHA256SUMS.
Each record gains `image.index`, the digest of the image index assembled from both archives, and `image.run`, the run
that keeps the archives; the publication pushes that index from that run's archives. Prints the index digest.
"""

import argparse
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

from image_index import assemble as assemble_index
from kernel_artifacts import ROOT, archive_name, pins, sha256


def require_entries(directory, names):
    if {path.name for path in directory.iterdir()} != set(names):
        raise ValueError(f"{directory}: expected exactly {', '.join(sorted(names))}")


def assemble(version, tested, output, run):
    architectures = {"amd64": "linux-x86_64", "arm64": "linux-arm64"}
    require_entries(tested, [f"product-release-{arch}" for arch in architectures])
    source = subprocess.check_output(["git", "rev-parse", "--short=12", "HEAD"], cwd=ROOT, text=True).strip()
    pin = pins()
    packages = []
    records = {}
    archives = {}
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
        expected = {"releaseTag": pin["releaseTag"], "archiveAsset": archive_name(kernel_arch),
                    "archiveSha256": pin["archives"][kernel_arch],
                    "workerdCommit": pin["workerdCommit"], "workerdTree": pin["workerdTree"]}
        if any(kernel[key] != value for key, value in expected.items()):
            raise ValueError(f"{record_path}: kernel differs from the {kernel_arch} pin")
        for key, filename in files.items():
            path = directory / filename
            digest = sha256(path)
            asset = record[key]
            if (asset["file"], asset["bytes"], asset["sha256"]) != (filename, path.stat().st_size, digest):
                raise ValueError(f"{path}: does not match its build record")
        packages.append(directory / files["package"])
        records[record_path.name] = record
        archives[arch] = directory / files["image"]

    output.mkdir()
    with tempfile.TemporaryDirectory() as work:
        index = assemble_index(archives, Path(work) / "oci")
    for name, record in records.items():
        record["image"].update(index=index, run=run)
        (output / name).write_text(json.dumps(record, indent=2) + "\n")
    for path in packages:
        shutil.copyfile(path, output / path.name)
    with (output / "SHA256SUMS").open("w") as sums:
        for path in sorted(output.iterdir()):
            if path.name != "SHA256SUMS":
                print(f"{sha256(path)}  {path.name}", file=sums)
    return index


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version")
    parser.add_argument("tested", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--run", type=int, required=True, help="the release workflow run that keeps the image archives")
    args = parser.parse_args()
    try:
        print(assemble(args.version, args.tested, args.output, args.run))
    except (OSError, ValueError, KeyError, TypeError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"{error}\n")
