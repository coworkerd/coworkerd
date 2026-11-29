#!/usr/bin/env python3
"""Exercise the packaging and fetch commands with small archive fixtures."""

import json
import os
from pathlib import Path
import shutil
import struct
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from kernel_artifacts import ARCHITECTURES, BINARIES, PROFILED, ROOT, LEGACY_RELEASE, archive_name, fork_default_tree, git, sha256


class KernelArtifactsTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        scripts = self.root / "scripts"
        scripts.mkdir()
        for name in ("kernel_artifacts.py", "package-kernel.py", "fetch-kernel.py", "kernel-release.py",
                     "syscall-allowlist-check.py"):
            shutil.copyfile(ROOT / "scripts" / name, scripts / name)
        self.checkout = self.root / "workerd"
        self.checkout.mkdir()
        self.pin = self.root / "kernel" / "artifacts.json"
        self.pin.parent.mkdir()
        for directory in (self.checkout, self.root):
            self.git(directory, "init", "-q")
            self.git(directory, "commit", "--allow-empty", "-qm", "Fixture base")
        with (self.checkout / ".git/info/exclude").open("a") as stream:
            stream.write("/bazel-bin/\n")
        source = self.checkout / "fixture.c++"
        source.write_text("// Kernel artifact test fixture\n")
        self.git(self.checkout, "add", ".")
        self.git(self.checkout, "commit", "-qm", "Fixture kernel change")
        self.commit = self.git(self.checkout, "rev-parse", "HEAD").decode().strip()
        self.tree = self.git(self.checkout, "rev-parse", "HEAD^{tree}").decode().strip()
        self.tag = f"kernel-{self.commit[:12]}"
        self.write_pins(dict.fromkeys(ARCHITECTURES))
        self.out = self.root / "local release"
        self.allowlist = self.root / "allowlist"
        self.allowlist.mkdir()

    def git(self, directory, *args):
        return subprocess.check_output(["git", "-C", str(directory), "-c", "user.name=Test",
                                        "-c", "user.email=test@example.invalid", *args])

    def run_script(self, name, *args, ok=True, env=None):
        result = subprocess.run([sys.executable, str(self.root / "scripts" / name), *args],
                                capture_output=True, text=True, env=env)
        if ok:
            self.assertEqual(result.returncode, 0, result.stderr)
        else:
            self.assertNotEqual(result.returncode, 0, result.stdout)
        return result

    def write_build(self, arch):
        machine, elf_machine = ARCHITECTURES[arch]
        for name, relative in BINARIES.items():
            path = self.checkout / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            # Only the ELF headers are needed. The fixture is never executed.
            path.write_bytes(b"\x7fELF\x02\x01\x01" + b"\0" * 9
                             + struct.pack("<HH", 3, elf_machine) + b"\0" * 44 + name.encode())
            path.chmod(0o755)
        workerd = sha256(self.checkout / BINARIES[PROFILED[0]])
        record = {"architecture": machine, "workerd": {"sha256": workerd},
                  "profiles": [{"run": "fixture"}], "generatedAt": "fixture"}
        for kind in ("startup", "steady"):
            name = f"coworkerd-syscalls-{kind}.txt"
            path = self.allowlist / name
            path.write_text(f"# workerd-sha256 {workerd}\n0\n")
            record[kind] = {"file": name, "sha256": sha256(path), "count": 1}
        (self.allowlist / "allowlist.json").write_text(json.dumps(record))

    def write_pins(self, archives, **fields):
        self.pin.write_text(json.dumps({
            "workerdCommit": self.commit, "workerdTree": self.tree,
            "archives": archives, **fields,
        }))

    def package(self, arch, *, ok=True):
        return self.run_script("package-kernel.py", "--arch", arch, "--checkout", str(self.checkout),
                               "--allowlist", str(self.allowlist), "--out", str(self.out), ok=ok)

    def fetch(self, arch, *args, ok=True):
        return self.run_script("fetch-kernel.py", "--arch", arch, *args, ok=ok)

    def test_package_fetch_and_refuse_wrong_archive(self):
        pins = {}
        for arch in ARCHITECTURES:
            self.write_build(arch)
            asset = self.out / archive_name(arch)
            self.package(arch)
            pins[arch] = sha256(asset)
            self.package(arch)
            self.assertEqual(sha256(asset), pins[arch], "packaging stable inputs must be deterministic")
        self.assertEqual((self.out / "SHA256SUMS").read_text().splitlines(),
                         [f"{pins[arch]}  {archive_name(arch)}" for arch in sorted(pins)])
        self.write_pins(pins)
        for arch, digest in pins.items():
            with self.subTest(arch=arch):
                asset = self.out / archive_name(arch)
                original = asset.read_bytes()
                # Keep a real archive and publish its modified checksum beside it.
                asset.write_bytes(original + b"\0")
                (self.out / "SHA256SUMS").write_text(f"{sha256(asset)}  {asset.name}\n")
                result = self.fetch(arch, "--local-dir", str(self.out), ok=False)
                self.assertIn("SHA-256 mismatch", result.stderr)
                self.assertFalse((self.root / ".cache/kernel" / digest).exists())
                self.assertFalse(list((self.root / "build/kernel").glob(f"kernel-*/{arch}/{digest}")))

                asset.write_bytes(original)
                self.assertEqual(self.fetch(arch, "--sha256").stdout.strip(), digest)
                installed = Path(self.fetch(arch, "--local-dir", str(self.out)).stdout.strip())
                self.assertEqual(installed.name, digest)
                self.assertEqual(self.fetch(arch, "--installed").stdout.strip(), str(installed))
                self.assertEqual(self.fetch(arch).stdout.strip(), str(installed))
                for name in BINARIES:
                    self.assertEqual((installed / name).stat().st_mode & 0o777, 0o755)
                self.assertTrue((installed / "allowlist/allowlist.json").is_file())
                (self.root / ".cache/kernel" / digest / asset.name).write_bytes(b"damaged cache")
                self.assertIn("SHA-256 mismatch", self.fetch(arch, ok=False).stderr)

    def test_refuse_wrong_architecture_and_mismatched_allowlist(self):
        self.write_build("linux-x86_64")
        wrong_arch = self.package("linux-arm64", ok=False)
        self.assertIn("not an executable ELF64 for linux-arm64", wrong_arch.stderr)
        with (self.allowlist / "coworkerd-syscalls-startup.txt").open("a") as stream:
            stream.write("1\n")
        mismatch = self.package("linux-x86_64", ok=False)
        self.assertIn("allowlist.json says", mismatch.stderr)
        self.assertFalse(self.out.exists() and list(self.out.glob("*.tar.gz")))

    def test_refuse_startup_only_calls_in_steady_table(self):
        for arch, numbers in (("linux-x86_64", (59, 317, 322)), ("linux-arm64", (221, 277, 281))):
            with self.subTest(arch=arch):
                self.write_build(arch)
                record_path = self.allowlist / "allowlist.json"
                record = json.loads(record_path.read_text())
                entries = [f"{number} # fixture\n" for number in numbers]
                startup = self.allowlist / record["startup"]["file"]
                startup.write_text(startup.read_text() + "".join(entries))
                record["startup"].update(sha256=sha256(startup), count=4)
                record_path.write_text(json.dumps(record))
                self.package(arch)

                steady = self.allowlist / record["steady"]["file"]
                original = steady.read_text()
                for number, call in zip(numbers, ("execve", "seccomp", "execveat")):
                    # The numeric entry is authoritative even with an unrelated label or a preceding call.
                    steady.write_text(f"{original}  1\t{number} # fixture\n")
                    record["steady"].update(sha256=sha256(steady), count=3)
                    record_path.write_text(json.dumps(record))
                    result = self.package(arch, ok=False)
                    self.assertIn(f"allows startup-only calls: {call} ({number})", result.stderr)

    def test_missing_pin_and_stale_checkout(self):
        arch = "linux-arm64"
        self.assertEqual(self.fetch(arch, "--installed").stdout, "")
        self.assertIn("Building the kernel from source", self.fetch(arch, ok=False).stderr)
        self.write_build(arch)
        (self.checkout / "fixture.c++").write_text("// Changed after checkout\n")
        self.assertIn("workerd checkout must be clean", self.package(arch, ok=False).stderr)

    def test_refuse_archive_for_a_different_workerd_commit_or_tree(self):
        arch = "linux-arm64"
        self.write_build(arch)
        self.package(arch)
        digests = {arch: sha256(self.out / archive_name(arch)), "linux-x86_64": None}
        # Keep the tag prefix and exact archive bytes. The full commit in the record must still match.
        other_commit = self.commit[:12] + ("0" if self.commit[12] != "0" else "1") + self.commit[13:]
        for fields in ({"workerdCommit": other_commit}, {"workerdTree": "0" * 40}):
            with self.subTest(fields=fields):
                self.write_pins(digests, **fields)
                result = self.fetch(arch, "--local-dir", str(self.out), ok=False)
                self.assertIn("kernel build record does not match", result.stderr)

    def test_legacy_release_mapping_is_fixed(self):
        legacy = LEGACY_RELEASE
        self.pin.write_text(json.dumps(legacy))
        arch = "linux-arm64"
        self.assertEqual(self.fetch(arch, "--sha256").stdout.strip(), legacy["archives"][arch])
        for fields in ({"workerdCommit": self.commit}, {"workerdTree": self.tree},
                       {"archives": dict.fromkeys(ARCHITECTURES)}):
            with self.subTest(fields=fields):
                self.pin.write_text(json.dumps({**legacy, **fields}))
                result = self.fetch(arch, "--sha256", ok=False)
                self.assertIn("must match the recorded fork commit, tree and digests", result.stderr)

    def test_default_branch_requires_ancestry(self):
        self.git(self.checkout, "config", "uploadpack.allowFilter", "true")
        branch = self.git(self.checkout, "branch", "--show-current").decode().strip()
        self.git(self.checkout, "branch", "new-default")
        self.git(self.checkout, "commit", "--allow-empty", "-qm", "New default tip")
        with patch("kernel_artifacts.WORKERD_REPO", self.checkout.as_uri()):
            self.assertEqual(fork_default_tree(self.commit), self.tree)
            other = self.git(self.checkout, "rev-parse", "HEAD").decode().strip()
            # Keep the non-default commit visible in the repository.
            self.git(self.checkout, "checkout", "-q", "new-default")
            self.assertNotEqual(branch, "new-default")
            with self.assertRaisesRegex(ValueError, "outside the history"):
                fork_default_tree(other)

    def test_default_branch_fetch_retries_two_transient_errors(self):
        self.git(self.checkout, "config", "uploadpack.allowFilter", "true")
        failures = [subprocess.CalledProcessError(128, "git fetch"), subprocess.TimeoutExpired("git fetch", 60)]

        def flaky_git(directory, *args, **kwargs):
            if "fetch" in args and failures:
                raise failures.pop(0)
            return git(directory, *args, **kwargs)

        with patch("kernel_artifacts.WORKERD_REPO", self.checkout.as_uri()), \
                patch("kernel_artifacts.git", side_effect=flaky_git) as calls, \
                patch("kernel_artifacts.time.sleep") as sleep:
            self.assertEqual(fork_default_tree(self.commit), self.tree)
        self.assertEqual([call.kwargs["timeout"] for call in calls.call_args_list if "fetch" in call.args], [60] * 3)
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [1, 2])

    def test_default_branch_fetch_fails_closed_after_three_attempts(self):
        failure = subprocess.CalledProcessError(128, "git fetch")
        with patch("kernel_artifacts.git", side_effect=[None, failure, failure, failure]) as calls, \
                patch("kernel_artifacts.time.sleep"):
            with self.assertRaisesRegex(ValueError, "could not fetch the workerd default branch after 3 attempts"):
                fork_default_tree(self.commit)
        self.assertEqual(sum("fetch" in call.args for call in calls.call_args_list), 3)

    def test_bundle_requires_one_run_and_a_profile_of_the_threaded_binary(self):
        commit = self.git(self.root, "rev-parse", "HEAD").decode().strip()
        env = {**os.environ, "GITHUB_REPOSITORY": "example/kernel", "GITHUB_RUN_ID": "42",
               "GITHUB_RUN_ATTEMPT": "1", "GITHUB_WORKFLOW_SHA": commit}
        verify_args = ("--commit", commit, "--workerd-commit", self.commit, "--workerd-tree", self.tree)
        pins = {}
        for arch in ARCHITECTURES:
            self.write_build(arch)
            digests = [sha256(self.checkout / relative) for relative in BINARIES.values()]
            allowlist = self.allowlist / "allowlist.json"
            record = json.loads(allowlist.read_text())
            record["workerd"]["sha256s"] = digests
            record["profiles"] = [{"run": name, "workerdSha256": digest} for name, digest in zip(BINARIES, digests)]
            for kind in ("startup", "steady"):
                path = self.allowlist / record[kind]["file"]
                path.write_text(f"# workerd-sha256 {digests[0]}\n# workerd-sha256 {digests[1]}\n0\n")
                record[kind]["sha256"] = sha256(path)
            allowlist.write_text(json.dumps(record))
            self.run_script("package-kernel.py", "--github-run", "--arch", arch, "--allowlist", str(self.allowlist),
                            "--out", str(self.out), env=env)
            pins[arch] = sha256(self.out / archive_name(arch))
        self.run_script("kernel-release.py", "assemble", str(self.out), *verify_args, env=env)
        self.run_script("kernel-release.py", "verify", str(self.out), *verify_args, env=env)
        wrong_attempt = self.run_script("kernel-release.py", "verify", str(self.out), *verify_args,
                                        "--attempt", "2", env=env, ok=False)
        self.assertIn("kernel build record does not match", wrong_attempt.stderr)

        tag = f"{self.tag}-run-42-1"
        self.write_pins(pins, releaseTag=tag)
        arch = "linux-arm64"
        installed = Path(self.fetch(arch, "--local-dir", str(self.out)).stdout.strip())
        self.assertEqual(installed.parent.parent.name, tag)
        expected = {"path": str(installed), "archive": {
            "releaseTag": tag, "archiveAsset": archive_name(arch), "archiveSha256": pins[arch],
            "workerdCommit": self.commit, "workerdTree": self.tree,
        }}
        mirrored = self.fetch(arch, "--local-dir", str(self.out), "--json")
        self.assertEqual(json.loads(mirrored.stdout), expected)
        self.assertEqual(json.loads(self.fetch(arch, "--json").stdout), expected)

        record["profiles"].pop()
        allowlist.write_text(json.dumps(record))
        self.run_script("package-kernel.py", "--github-run", "--arch", arch, "--allowlist", str(self.allowlist),
                        "--out", str(self.out), env=env)
        wrong_profile = self.run_script("kernel-release.py", "assemble", str(self.out), *verify_args,
                                        env=env, ok=False)
        self.assertIn("syscall profiles must cover the threaded executable", wrong_profile.stderr)

        # A table made after the node stopped starting the upstream binary names the threaded one alone.
        for each in ARCHITECTURES:
            self.write_build(each)
            threaded = sha256(self.checkout / BINARIES[PROFILED[0]])
            record = json.loads(allowlist.read_text())
            record["workerd"]["sha256s"] = [threaded]
            record["profiles"] = [{"run": PROFILED[0], "workerdSha256": threaded}]
            allowlist.write_text(json.dumps(record))
            self.run_script("package-kernel.py", "--github-run", "--arch", each, "--allowlist", str(self.allowlist),
                            "--out", str(self.out), env=env)
        self.run_script("kernel-release.py", "assemble", str(self.out), *verify_args, env=env)


if __name__ == "__main__":
    unittest.main()
