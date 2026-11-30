"""Identity and layout shared by the kernel packaging and fetch commands."""

import hashlib
import json
from pathlib import Path
import platform
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import time


ROOT = Path(__file__).resolve().parents[1]
WORKERD_REPO = "https://github.com/coworkerd/workerd.git"
PIN_FILE = "kernel/artifacts.json"
# The 0.6.0 archives predate the fork pin. Their exact bytes and recorded tree are
# bound to this one commit by the replay documented in docs/kernel.md.
LEGACY_RELEASE = {
    "workerdCommit": "0066610062c54d89c5cc4166665039fcb999c6e0",
    "workerdTree": "d848093334e390d73876f1d3a1c33e9ba0c4775e",
    "releaseTag": "kernel-v1.20261114.1-74e5fd2112ec-run-46151891893-1",
    "archives": {
        "linux-x86_64": "682c150fe4d7019caef236dadc798a7f7b01d18d73ef896b66e4826ce0b46cf6",
        "linux-arm64": "d726b95ab9204e4ca6ae47acb45a9c29904bdec9f1bcd9259571bc47534fd552",
    },
}
RELEASES = "https://github.com/coworkerd/coworkerd/releases"
ARCHITECTURES = {"linux-x86_64": ("x86_64", 62), "linux-arm64": ("aarch64", 183)}
ALIASES = {"x86_64": "linux-x86_64", "amd64": "linux-x86_64",
           "aarch64": "linux-arm64", "arm64": "linux-arm64"}
BINARIES = {
    "workerd": "bazel-bin/src/workerd/server/workerd",
    "coworkerd-threaded": "bazel-bin/src/workerd/threaded/coworkerd-threaded",
}
# The node starts only the threaded executable, so the profile run can observe only that one, and the
# system call tables are made from it and name it. The upstream binary stays in the archive for now.
PROFILED = ("coworkerd-threaded",)
ALLOWLIST = ("allowlist.json", "coworkerd-syscalls-startup.txt", "coworkerd-syscalls-steady.txt")
RECORD = "kernel.json"
FILES = (*BINARIES, *(f"allowlist/{name}" for name in ALLOWLIST))
MODES = {path: 0o755 if path in BINARIES else 0o644 for path in (*FILES, RECORD)}


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def json_text(value):
    return json.dumps(value, indent=2, sort_keys=True) + "\n"


def architecture(value):
    result = value or ALIASES.get(platform.machine())
    if result not in ARCHITECTURES:
        raise ValueError("unsupported machine; specify --arch linux-x86_64 or linux-arm64")
    return result


def is_commit(value):
    return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{40}", value) is not None


def pause(seconds):
    # The retry delay has a name of its own. A test that replaces time.sleep itself also replaces it
    # under subprocess's wait for a child that has a timeout, which polls through time.sleep.
    time.sleep(seconds)


def git(directory, *args, timeout=None):
    return subprocess.check_output(["git", "-C", str(directory), *args], text=True, timeout=timeout).strip()


def checkout_identity(directory, commit):
    if not is_commit(commit) or git(directory, "rev-parse", "HEAD") != commit:
        raise ValueError(f"{directory}: check out the expected workerd commit {commit}")
    if git(directory, "status", "--porcelain", "--untracked-files=all"):
        raise ValueError(f"{directory}: workerd checkout must be clean")
    return {"workerdCommit": commit, "workerdTree": git(directory, "show", "-s", "--format=%T", "HEAD")}


def fork_default_tree(commit):
    if not is_commit(commit):
        raise ValueError("expected a full lowercase workerd commit SHA")
    with tempfile.TemporaryDirectory(prefix="workerd-history-") as scratch:
        git(scratch, "init", "--bare", "--quiet")
        # Fetch commit history only. HEAD follows the fork's current default branch.
        for attempt in range(1, 4):
            try:
                git(scratch, "-c", "protocol.version=2", "fetch", "--quiet", "--no-tags", "--filter=tree:0",
                    WORKERD_REPO, "HEAD", timeout=60)
            except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
                if attempt == 3:
                    raise ValueError(f"could not fetch the workerd default branch after {attempt} attempts") from error
                print(f"workerd default branch fetch attempt {attempt} failed ({error}); retrying",
                      file=sys.stderr)
                pause(attempt)
            else:
                break
        if subprocess.run(["git", "-C", scratch, "merge-base", "--is-ancestor", commit, "FETCH_HEAD"],
                          stderr=subprocess.DEVNULL).returncode != 0:
            raise ValueError(f"{commit} is outside the history of the default branch of {WORKERD_REPO}")
        # Read the commit header directly so a missing tree cannot trigger a lazy fetch.
        raw = subprocess.check_output(["git", "-C", scratch, "cat-file", "commit", commit])
        return raw.split(b"\n", 1)[0].removeprefix(b"tree ").decode("ascii")


def release_tag(commit):
    if not is_commit(commit):
        raise ValueError("expected a full lowercase workerd commit SHA")
    return f"kernel-{commit[:12]}"


def run_identity(repository, run_id, attempt, workflow_commit):
    if (not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repository)
            or not re.fullmatch(r"[1-9][0-9]*", run_id) or not re.fullmatch(r"[1-9][0-9]*", attempt)
            or not re.fullmatch(r"[0-9a-f]{40}", workflow_commit)):
        raise ValueError("invalid GitHub Actions run identity")
    return {"repository": repository, "runId": int(run_id), "runAttempt": int(attempt),
            "workflowCommit": workflow_commit,
            "url": f"https://github.com/{repository}/actions/runs/{run_id}/attempts/{attempt}"}


def hosted_release_tag(commit, run):
    return f"{release_tag(commit)}-run-{run['runId']}-{run['runAttempt']}"


def archive_name(arch):
    return f"coworkerd-kernel-{arch}.tar.gz"


def pins(source=ROOT):
    record = json.loads((source / PIN_FILE).read_text())
    if not all(is_commit(record[key]) for key in ("workerdCommit", "workerdTree")):
        raise ValueError(f"invalid workerd commit or tree in {PIN_FILE}")
    archives = record["archives"]
    if not isinstance(archives, dict) or archives.keys() != ARCHITECTURES.keys() or any(
        value is not None and (not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value))
        for value in archives.values()
    ):
        raise ValueError(f"invalid archive pins in {PIN_FILE}")
    tag = release_tag(record["workerdCommit"])
    download_tag = record.setdefault("releaseTag", tag)
    if download_tag == LEGACY_RELEASE["releaseTag"]:
        if any(record[key] != value for key, value in LEGACY_RELEASE.items()):
            raise ValueError("the 0.6.0 kernel archive pins must match the recorded fork commit, tree and digests")
    elif not isinstance(download_tag, str) or (download_tag != tag and not re.fullmatch(
        re.escape(tag) + r"-run-[1-9][0-9]*-[1-9][0-9]*", download_tag
    )):
        raise ValueError(f"invalid release tag for workerd commit in {PIN_FILE}")
    return record


def archive_identity(pin):
    expected = {
        "releaseTag": pin["releaseTag"].split("-run-", 1)[0],
        "workerdTree": pin["workerdTree"],
    }
    if pin["releaseTag"] != LEGACY_RELEASE["releaseTag"]:
        expected["workerdCommit"] = pin["workerdCommit"]
    return expected


def check_binary(path, arch):
    expected = ARCHITECTURES[arch][1]
    if not path.is_file() or not path.stat().st_mode & 0o111:
        raise ValueError(f"{path} is not an executable file")
    with path.open("rb") as stream:
        header = stream.read(64)
    if (len(header) != 64 or header[:7] != b"\x7fELF\x02\x01\x01"
            or struct.unpack_from("<HH", header, 16) not in ((2, expected), (3, expected))):
        raise ValueError(f"{path} is not an executable ELF64 for {arch}")


def check_allowlist(directory, workerd_sha256, arch):
    record = json.loads((directory / ALLOWLIST[0]).read_text())
    if record["architecture"] != ARCHITECTURES[arch][0]:
        raise ValueError(f"{directory}: allowlist architecture does not match {arch}")
    for kind, name in zip(("startup", "steady"), ALLOWLIST[1:]):
        if record[kind]["file"] != name:
            raise ValueError(f"{directory}: expected {kind} allowlist file {name}")
    return subprocess.check_output(
        [sys.executable, str(ROOT / "scripts/syscall-allowlist-check.py"), str(directory), workerd_sha256],
        text=True,
    ).strip()


def verify_archive(path, expected):
    actual = sha256(path)
    if actual != expected:
        raise ValueError(f"{path.name}: SHA-256 mismatch (expected {expected}, got {actual})")


def metadata(archive, expected):
    member = archive.next()
    if member is None or member.name != RECORD or not member.isfile() or member.size > 65536:
        raise ValueError(f"archive must start with its {RECORD} build record")
    with archive.extractfile(member) as stream:
        data = stream.read()
    record = json.loads(data)
    if any(record.get(key) != value for key, value in expected.items()) or set(record["files"]) != set(FILES):
        raise ValueError("kernel build record does not match this checkout, architecture or layout")
    return data, record["files"]


def check_install(directory, record, files, arch):
    if (directory / RECORD).read_bytes() != record:
        raise ValueError(f"{directory / RECORD} does not match the verified archive")
    for name, digest in files.items():
        if sha256(directory / name) != digest:
            raise ValueError(f"{directory / name} does not match the verified archive")
    for name in BINARIES:
        check_binary(directory / name, arch)
    check_allowlist(directory / "allowlist", files[PROFILED[0]], arch)


def unpack(archive, directory, record):
    (directory / "allowlist").mkdir(parents=True)
    (directory / RECORD).write_bytes(record)
    remaining = set(FILES)
    while (member := archive.next()) is not None:
        if member.name not in remaining or not member.isfile():
            raise ValueError(f"unexpected archive entry {member.name!r}")
        remaining.remove(member.name)
        path = directory / member.name
        with archive.extractfile(member) as source, path.open("xb") as target:
            shutil.copyfileobj(source, target)
        path.chmod(MODES[member.name])
    if remaining:
        raise ValueError(f"missing archive entries: {', '.join(sorted(remaining))}")
