#!/usr/bin/env python3
"""Assemble the multi-architecture image index of a release from its two image archives.

  image_index.py LAYOUT AMD64_ARCHIVE ARM64_ARCHIVE

Copies each archive (`docker save` output, gzip-compressed) into the new OCI layout LAYOUT with skopeo, checks each
manifest and configuration against its architecture, makes the index of both the layout's only entry and prints its
digest. `skopeo copy --all --preserve-digests oci:LAYOUT docker://ghcr.io/coworkerd/coworkerd:<version>` pushes it
under that digest. The release workflow writes the digest into the release records; the publication assembles the
index again from the same archives and pushes it only when the digest is the same. skopeo compresses the layers, so
the digest also depends on the skopeo build: both workflows use the one of the ubuntu-24.04 runner image, and another
digest stops the publication.
"""

import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

ARCHITECTURES = ("amd64", "arm64")
SOURCE = "https://github.com/coworkerd/coworkerd"
MANIFEST = "application/vnd.oci.image.manifest.v1+json"
INDEX = "application/vnd.oci.image.index.v1+json"
# Only the two local transports; no registry is consulted.
POLICY = {"default": [{"type": "reject"}],
          "transports": {transport: {"": [{"type": "insecureAcceptAnything"}]} for transport in ("docker-archive", "oci")}}


def blob(layout, digest, what):
    if not digest.startswith("sha256:"):
        raise ValueError(f"unexpected {what} digest: {digest}")
    data = (layout / "blobs" / "sha256" / digest.removeprefix("sha256:")).read_bytes()
    if hashlib.sha256(data).hexdigest() != digest.removeprefix("sha256:"):
        raise ValueError(f"the {what} blob does not match its digest")
    return data


def assemble(archives, layout):
    layout.mkdir()
    with tempfile.TemporaryDirectory() as work:
        work = Path(work)
        policy = work / "policy.json"
        policy.write_text(json.dumps(POLICY))
        (work / "registries.conf").write_text("")
        environment = {**os.environ, "CONTAINERS_REGISTRIES_CONF": str(work / "registries.conf")}
        subprocess.run(["skopeo", "--version"], stdout=sys.stderr, check=True)
        for arch in ARCHITECTURES:
            tar = work / f"{arch}.tar"
            with gzip.open(archives[arch], "rb") as source, tar.open("wb") as target:
                shutil.copyfileobj(source, target, 1 << 20)
            subprocess.run(["skopeo", "--policy", str(policy), "copy", "--format", "oci",
                            f"docker-archive:{tar}", f"oci:{layout}:{arch}"],
                           env=environment, stdout=sys.stderr, check=True)
            tar.unlink()

    entries = json.loads((layout / "index.json").read_text())["manifests"]
    by_name = {entry.get("annotations", {}).get("org.opencontainers.image.ref.name"): entry for entry in entries}
    if len(entries) != len(ARCHITECTURES) or set(by_name) != set(ARCHITECTURES):
        raise ValueError(f"{layout}: expected one manifest for each of {', '.join(ARCHITECTURES)}")
    manifests = []
    for arch in ARCHITECTURES:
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


if __name__ == "__main__":
    if len(sys.argv) != 4:
        sys.exit(__doc__.split("\n\n")[1])
    try:
        print(assemble(dict(zip(ARCHITECTURES, map(Path, sys.argv[2:]))), Path(sys.argv[1])))
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as error:
        sys.exit(f"{error}")
