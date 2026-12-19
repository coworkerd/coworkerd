#!/usr/bin/env python3
"""Verify the tested architecture artifacts and assemble the draft release assets and the image layout.

The draft gets the packages, the records and SHA256SUMS; the image archives are not release files. LAYOUT becomes the
OCI layout of the multi-architecture image index assembled from both archives, which the release workflow keeps as an
artifact of its run and the publication pushes as it is. Each record gains `image.index`, the digest of that index, and
`image.run`, the run that keeps the layout. Prints the index digest.
"""

import argparse
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

from kernel_artifacts import ROOT, archive_name, pins, sha256

SOURCE = "https://github.com/coworkerd/coworkerd"
MANIFEST = "application/vnd.oci.image.manifest.v1+json"
INDEX = "application/vnd.oci.image.index.v1+json"
# Only the two local transports; no registry is consulted.
POLICY = {"default": [{"type": "reject"}],
          "transports": {transport: {"": [{"type": "insecureAcceptAnything"}]} for transport in ("docker-archive", "oci")}}


def require_entries(directory, names):
    if {path.name for path in directory.iterdir()} != set(names):
        raise ValueError(f"{directory}: expected exactly {', '.join(sorted(names))}")


def blob(layout, digest, what):
    if not digest.startswith("sha256:"):
        raise ValueError(f"unexpected {what} digest: {digest}")
    data = (layout / "blobs" / "sha256" / digest.removeprefix("sha256:")).read_bytes()
    if hashlib.sha256(data).hexdigest() != digest.removeprefix("sha256:"):
        raise ValueError(f"the {what} blob does not match its digest")
    return data


def assemble_index(archives, layout):
    """Copy each archive (`docker save` output, gzip-compressed) into the new OCI layout with skopeo, check each
    manifest and configuration against its architecture, and make the index of both the layout's only entry:
    `skopeo copy --all --preserve-digests oci:LAYOUT docker://...` pushes it under the returned digest."""
    layout.mkdir()
    with tempfile.TemporaryDirectory() as work:
        work = Path(work)
        policy = work / "policy.json"
        policy.write_text(json.dumps(POLICY))
        (work / "registries.conf").write_text("")
        environment = {**os.environ, "CONTAINERS_REGISTRIES_CONF": str(work / "registries.conf")}
        subprocess.run(["skopeo", "--version"], stdout=sys.stderr, check=True)
        for arch, archive in archives.items():
            tar = work / f"{arch}.tar"
            with gzip.open(archive, "rb") as source, tar.open("wb") as target:
                shutil.copyfileobj(source, target, 1 << 20)
            subprocess.run(["skopeo", "--policy", str(policy), "copy", "--format", "oci",
                            f"docker-archive:{tar}", f"oci:{layout}:{arch}"],
                           env=environment, stdout=sys.stderr, check=True)
            tar.unlink()

    entries = json.loads((layout / "index.json").read_text())["manifests"]
    by_name = {entry.get("annotations", {}).get("org.opencontainers.image.ref.name"): entry for entry in entries}
    if len(entries) != len(archives) or set(by_name) != set(archives):
        raise ValueError(f"{layout}: expected one manifest for each of {', '.join(archives)}")
    manifests = []
    for arch in archives:
        entry = by_name[arch]
        if entry.get("mediaType") != MANIFEST:
            raise ValueError(f"unexpected media type for {arch}: {entry.get('mediaType')}")
        manifest = blob(layout, entry["digest"], f"{arch} manifest")
        config = json.loads(blob(layout, json.loads(manifest)["config"]["digest"], f"{arch} configuration"))
        if (config.get("os"), config.get("architecture")) != ("linux", arch):
            raise ValueError(f"the {arch} archive holds {config.get('os')}/{config.get('architecture')}")
        platform = {"architecture": arch, "os": "linux"}
        if config.get("variant"):
            platform["variant"] = config["variant"]
        manifests.append({"mediaType": MANIFEST, "digest": entry["digest"], "size": len(manifest), "platform": platform})

    index = json.dumps({"schemaVersion": 2, "mediaType": INDEX, "manifests": manifests,
                        "annotations": {"org.opencontainers.image.source": SOURCE}}, separators=(",", ":")).encode()
    digest = "sha256:" + hashlib.sha256(index).hexdigest()
    (layout / "blobs" / "sha256" / digest.removeprefix("sha256:")).write_bytes(index)
    top = {"schemaVersion": 2, "manifests": [{"mediaType": INDEX, "digest": digest, "size": len(index)}]}
    (layout / "index.json").write_text(json.dumps(top, indent=2) + "\n")
    return digest


def assemble(version, tested, output, layout, run):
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
    index = assemble_index(archives, layout)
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
    parser.add_argument("layout", type=Path)
    parser.add_argument("--run", type=int, required=True, help="the release workflow run that keeps the layout")
    args = parser.parse_args()
    try:
        print(assemble(args.version, args.tested, args.output, args.layout, args.run))
    except (OSError, ValueError, KeyError, TypeError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"{error}\n")
