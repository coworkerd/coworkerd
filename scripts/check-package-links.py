#!/usr/bin/env python3
"""Check local file destinations in the staged Markdown guides."""

import argparse
import html
import re
from pathlib import Path
from urllib.parse import unquote, urlsplit


# Reference destinations can start on the following line, with no intervening blank line.
LINK = re.compile(
    r"(?:\]\(\s*|^ {0,3}\[[^\]\n]+\]:[ \t]*(?:\n[ \t]*)?)(?:<([^>\n]+)>|([^\s)<>]+))",
    re.M,
)
FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})(.*)$")


def prose(text):
    fence = ""
    for line in text.splitlines(keepends=True):
        marker = FENCE.match(line)
        if not fence and marker:
            fence = marker[1]
            yield "\n"  # Keep destinations from matching across a fenced block.
        elif fence and marker and marker[1].startswith(fence) and not marker[2].strip():
            fence = ""
        elif not fence:
            yield line


def check_links(root, guide):
    for link in LINK.finditer("".join(prose(guide.read_text(encoding="utf-8")))):
        destination = link[1] or link[2]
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
    root = parser.parse_args().stage.resolve()
    guides = [root / "INSTALL.md", *sorted((root / "docs").rglob("*.md"))]
    errors = [error for guide in guides for error in check_links(root, guide)]
    if errors:
        raise SystemExit("\n".join(errors))


if __name__ == "__main__":
    main()
