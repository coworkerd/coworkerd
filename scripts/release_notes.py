#!/usr/bin/env python3
"""Check the actual release body before building, and render it again with the final image digest."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from html import unescape
from importlib import import_module
import json
from pathlib import Path
import re
import subprocess
from urllib.parse import unquote, urlsplit

links = import_module("check-package-links")
ROOT = Path(__file__).resolve().parents[1]
LIMIT = 125000
PLACEHOLDER = "sha256:" + "0" * 64


def render(root, version, index):
    if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version) or version != json.loads(
            (root / "cli/package.json").read_text())["version"]:
        raise ValueError("expected the version of cli/package.json without v")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", index):
        raise ValueError("invalid image index digest")
    notes = (root / f"docs/releases/{version}.md").read_text(encoding="utf-8")
    if not notes.strip():
        raise ValueError("empty release notes")
    body = notes + (
        f"\n## Container image\n\n`ghcr.io/coworkerd/coworkerd:{version}` (`linux/amd64`, `linux/arm64`) "
        f"is pushed when this release is published. Its index digest is `{index}`. "
        f"Pin `ghcr.io/coworkerd/coworkerd@{index}` to run exactly this image.\n"
    )
    if len(body) >= LIMIT:
        raise ValueError(f"release notes with image section are {len(body)} characters, need fewer than {LIMIT}")
    return body


def check_remote(url):
    subprocess.run(["curl", "--silent", "--show-error", "--fail", "--location", "--max-time", "8",
                    "--proto", "=https,http", "--output", "/dev/null", "--url", url], check=True)


def check_links(root, version, body, fetch=check_remote):
    # The release tag does not exist at dispatch. Resolve its destinations at the checked-out commit.
    root = root.resolve()
    prefix = f"https://github.com/coworkerd/coworkerd/blob/v{version}/"
    targets = {unescape(body[start:end]) for start, end in links.destinations(body)}
    for _, block in links.prose(body):
        targets.update(re.findall(r"<(https?://[^>\s]+)>", block))
    remote = set()
    for target in sorted(targets):
        url = urlsplit(target)
        if target.startswith(prefix):
            path = (root / unquote(target[len(prefix):].split("#")[0].split("?")[0])).resolve()
            if not path.is_relative_to(root) or not path.is_file():
                raise ValueError(f"missing file at release commit: {target}")
            if url.fragment and path.suffix == ".md":
                headings = re.findall(r"^#{1,6}\s+(.+)$", path.read_text(encoding="utf-8"), re.M)
                anchors = {re.sub(r"[^\w -]", "", title.lower().strip()).replace(" ", "-") for title in headings}
                if unquote(url.fragment) not in anchors:
                    raise ValueError(f"missing heading at release commit: {target}")
        elif url.scheme in ("http", "https") and url.netloc:
            remote.add(url._replace(fragment="").geturl())
        else:
            raise ValueError(f"expected an absolute release link: {target}")
    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(fetch, sorted(remote)))
    return len(targets)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version")
    parser.add_argument("--index", help="render the final text to stdout instead of checking the links")
    args = parser.parse_args()
    notes = render(ROOT, args.version, PLACEHOLDER if args.index is None else args.index)
    if args.index is None:
        count = check_links(ROOT, args.version, notes)
        print(f"Release {args.version} including the image section: {len(notes)} characters, {count} links checked")
    else:
        print(notes, end="")
