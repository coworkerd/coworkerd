#!/usr/bin/env python3
"""Upload and activate one ES module using only Python 3's standard library."""

import argparse
import hashlib
import http.client
import io
import json
import os
from pathlib import Path
import re
import sys
import tarfile
from urllib.parse import urlsplit


class UploadFailure(RuntimeError):
    def __init__(self, message, uncertain):
        super().__init__(message)
        self.uncertain = uncertain


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("file", type=Path, help="one self-contained ES module")
    parser.add_argument("--url", required=True, help="control plane URL")
    parser.add_argument("--tenant", required=True)
    parser.add_argument("--worker", required=True)
    parser.add_argument("--version", required=True)
    parser.add_argument("--compatibility-date", default="2026-10-01")
    args = parser.parse_args()
    for name in (args.tenant, args.worker):
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", name):
            parser.error("tenant and Worker names use 1–63 lowercase letters, digits or hyphens")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+", args.version) or args.version in (".", ".."):
        parser.error("version must be a name made of letters, digits, '.', '_' or '-'")
    target = urlsplit(args.url)
    if target.scheme not in ("http", "https") or not target.hostname or target.username or target.password or target.query or target.fragment:
        parser.error("--url must be an HTTP(S) control plane URL without credentials, query or fragment")
    token = os.environ.get("COWCTL_TOKEN")
    if not token:
        parser.error("set COWCTL_TOKEN to a credential for this tenant")
    with args.file.open("rb") as file:
        source = file.read(10 * 1024 * 1024 + 1)
    if len(source) > 10 * 1024 * 1024:
        parser.error("the module exceeds the 10 MiB code limit")

    def encoded(value):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")

    def sha256(value):
        return hashlib.sha256(value).hexdigest()

    # These keys are in the package canonical order; there is no trailing newline.
    package = encoded({"modules": [{"bytes": len(source), "name": "index.js",
                                    "sha256": sha256(source), "type": "esm"}]})
    manifest = encoded({
        "workers": [{"workerId": args.worker, "activeVersion": args.version, "versions": [{
            "versionId": args.version, "format": "v2", "mainModule": "index.js",
            "compatibilityDate": args.compatibility_date, "contentHash": sha256(package),
        }]}],
        "routes": [{"host": "*", "pathPrefix": f"/{args.tenant}/{args.worker}", "workerId": args.worker}],
    })
    archive = io.BytesIO()
    with tarfile.open(fileobj=archive, mode="w", format=tarfile.PAX_FORMAT) as tar:
        for name, content in [("manifest.json", manifest),
                              (f"{args.worker}/{args.version}/package.json", package),
                              (f"{args.worker}/{args.version}/index.js", source)]:
            entry = tarfile.TarInfo(name)
            entry.size = len(content)
            entry.mode = 0o644
            tar.addfile(entry, io.BytesIO(content))
    connection_type = http.client.HTTPSConnection if target.scheme == "https" else http.client.HTTPConnection
    connection = connection_type(target.hostname, target.port, timeout=60)
    path = (target.path.rstrip("/") + f"/v1/tenants/{args.tenant}/workers/{args.worker}"
            f"/versions/{args.version}?activate=true")
    try:
        connection.request("PUT", path, body=archive.getvalue(), headers={
            "Authorization": f"Bearer {token}", "Content-Type": "application/x-tar",
        })
        response = connection.getresponse()
        body = response.read().decode("utf-8", errors="replace")
    except (OSError, http.client.HTTPException) as error:
        raise UploadFailure(str(error), uncertain=True) from error
    finally:
        connection.close()
    if not 200 <= response.status < 300:
        raise UploadFailure(f"HTTP {response.status}: {body}", uncertain=500 <= response.status < 600)
    print(body)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, http.client.HTTPException, RuntimeError) as error:
        print(f"Upload did not report success: {error}", file=sys.stderr)
        if isinstance(error, UploadFailure) and error.uncertain:
            print("Keep the same file, version and options when retrying; the write may have applied.", file=sys.stderr)
        sys.exit(1)
