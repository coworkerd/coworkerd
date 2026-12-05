#!/usr/bin/env python3
"""Resolve release-source links and check local destinations in packaged guides."""

import argparse
import html
from os.path import relpath
import re
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit


# Reference destinations can start on the following line, with no intervening blank line.
LINK = re.compile(
    r"(?:\]\(\s*|^ {0,3}\[[^\]\n]+\]:[ \t]*(?:\n[ \t]*)?)(?:<([^>\n]+)>|([^\s)<>]+))",
    re.M,
)
FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")


def prose(text):
    fence = ""
    start = offset = 0
    for line in text.splitlines(keepends=True):
        marker = FENCE.match(line)
        if not fence and marker:
            yield start, text[start:offset]
            fence = marker[1]
        elif fence and marker and marker[1].startswith(fence) and not marker[2].strip():
            fence = ""
            start = offset + len(line)
        offset += len(line)
    if not fence:
        yield start, text[start:]


def destinations(text):
    for offset, block in prose(text):
        for link in LINK.finditer(block):
            start, end = link.span(1 if link[1] else 2)
            yield offset + start, offset + end


def rewrite_links(root, guide, source_root, commit):
    relative = guide.relative_to(root)
    source_name = Path("install.md") if relative == Path("INSTALL.md") else relative.relative_to("docs")
    source_guides = source_root / "docs" / "guide"
    source = source_guides / source_name
    text = guide.read_text(encoding="utf-8")
    for start, end in reversed(list(destinations(text))):
        url = urlsplit(html.unescape(text[start:end]))
        path = unquote(url.path)
        if url.scheme or url.netloc or not path or path.startswith("/"):
            continue
        source_target = (source.parent / path).resolve()
        if not source_target.is_relative_to(source_root):
            continue
        if source_target.is_relative_to(source_guides):
            packaged = root / "docs" / source_target.relative_to(source_guides)
        else:
            packaged = root / source_target.relative_to(source_root)
        if packaged.resolve().is_relative_to(root) and packaged.exists():
            if (guide.parent / path).resolve() == packaged.resolve():
                continue
            target = quote(relpath(packaged, guide.parent))
        elif source_target.exists():
            kind = "tree" if source_target.is_dir() else "blob"
            repo_path = quote(source_target.relative_to(source_root).as_posix())
            target = f"https://github.com/coworkerd/coworkerd/{kind}/{commit}/{repo_path}"
        else:
            continue  # The link checker still reports dangling local destinations.
        if url.query:
            target += f"?{url.query}"
        if url.fragment:
            target += f"#{url.fragment}"
        text = text[:start] + target + text[end:]
    guide.write_text(text, encoding="utf-8")


def check_links(root, guide):
    text = guide.read_text(encoding="utf-8")
    for start, end in destinations(text):
        destination = text[start:end]
        url = urlsplit(html.unescape(destination))
        if url.scheme or url.netloc or not url.path:
            continue
        path = unquote(url.path)
        target = (guide.parent / path).resolve()
        if path.startswith("/") or not target.is_relative_to(root):
            yield f"{guide.relative_to(root)}: {destination} leaves the package"
        elif not target.exists():
            yield f"{guide.relative_to(root)}: {destination} is missing from the package"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", type=Path)
    parser.add_argument("--source-root", type=Path)
    parser.add_argument("--commit")
    args = parser.parse_args()
    if bool(args.source_root) != bool(args.commit):
        parser.error("--source-root and --commit must be used together")
    root = args.stage.resolve()
    guides = [root / "INSTALL.md", *sorted((root / "docs").rglob("*.md"))]
    if args.source_root:
        source_root = args.source_root.resolve()
        for guide in guides:
            rewrite_links(root, guide, source_root, args.commit)
    errors = [error for guide in guides for error in check_links(root, guide)]
    if errors:
        raise SystemExit("\n".join(errors))


if __name__ == "__main__":
    main()
