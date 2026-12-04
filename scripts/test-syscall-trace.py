#!/usr/bin/env python3
"""Check launcher trace boundaries and the allowlists generated from profiles."""

from contextlib import redirect_stdout
from importlib.util import module_from_spec, spec_from_file_location
from io import StringIO
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from syscall_trace import launcher_steady_start


class LauncherSteadyStartTest(unittest.TestCase):
    def steady_start(self, *calls):
        trace = [
            '10 1.000000 execve("/launcher", ["/launcher", "--", "/workerd"], []) = 0',
            '10 1.500000 prctl(PR_SET_DUMPABLE, SUID_DUMP_DISABLE) = 0',
            '10 2.000000 execve(0x1234, 0x2345, 0x3456) = 0',
            *calls,
        ]
        return launcher_steady_start(trace, '/workerd', '/launcher')

    def test_successful_disable_after_enable(self):
        for argument in ('SUID_DUMP_DISABLE', '0', '0x0'):
            with self.subTest(argument=argument):
                self.assertEqual(self.steady_start(
                    '10 3.000000 prctl(PR_SET_DUMPABLE, SUID_DUMP_USER) = 0',
                    f'10 4.000000 prctl(PR_SET_DUMPABLE, {argument}) = 0',
                ), 4.0)

    def test_enabling_dumpability_creates_no_boundary(self):
        self.assertIsNone(self.steady_start(
            '10 3.000000 prctl(PR_SET_DUMPABLE, SUID_DUMP_USER) = 0',
            '10 4.000000 prctl(PR_SET_DUMPABLE, 1) = 0',
        ))

    def test_failed_disable_creates_no_boundary(self):
        self.assertIsNone(self.steady_start(
            '10 3.000000 prctl(PR_SET_DUMPABLE, SUID_DUMP_DISABLE) = -1 EINVAL (Invalid argument)',
        ))


class HostVariantAllowlistTest(unittest.TestCase):
    protection_key_calls = {"pkey_mprotect": 329, "pkey_alloc": 330, "pkey_free": 331}

    def generate(self, architecture, totals):
        path = Path(__file__).with_name("syscall-allowlist.py")
        spec = spec_from_file_location("syscall_allowlist", path)
        generator = module_from_spec(spec)
        spec.loader.exec_module(generator)
        ordinary_calls = sorted({"read", *generator.ALWAYS, *generator.STARTUP_ONLY_ALWAYS, *generator.AMD64_ALWAYS})
        numbers = {**{call: i for i, call in enumerate(ordinary_calls)}, **self.protection_key_calls}
        with tempfile.TemporaryDirectory() as scratch:
            directory = Path(scratch)
            profile = directory / "profile.json"
            profile.write_text(json.dumps({"totals": totals}))
            binary = directory / "workerd"
            binary.write_bytes(b"fixture")
            output = StringIO()
            argv = [str(path), "--profile", str(profile), "--workerd", str(binary), "--out", scratch]
            with patch.object(generator, "numbers", return_value=numbers), \
                    patch.object(generator.platform, "machine", return_value=architecture), \
                    patch.object(generator.sys, "argv", argv), redirect_stdout(output):
                self.assertEqual(generator.main(), 0)
            record = json.loads((directory / "allowlist.json").read_text())
            self.assertEqual(json.loads(output.getvalue())["hostVariants"], record["hostVariants"])
            tables = [set((directory / record[phase]["file"]).read_text().splitlines())
                      for phase in ("startup", "steady")]
            return record, tables

    def test_amd64_tables_include_unobserved_calls(self):
        record, tables = self.generate("x86_64", {"startup": {"read": 1}, "request": {"read": 1}})
        self.assertEqual(set(record["hostVariants"]), set(self.protection_key_calls))
        for call, number in self.protection_key_calls.items():
            self.assertFalse(record["hostVariants"][call]["observed"], call)
            self.assertTrue(record["hostVariants"][call]["reason"], call)
            for table in tables:
                self.assertIn(f"{number}\t# {call}", table)

    def test_summary_preserves_observation_for_each_call(self):
        record, _ = self.generate("x86_64", {"startup": {"pkey_alloc": 1}, "request": {"pkey_mprotect": 3}})
        self.assertEqual({call: entry["observed"] for call, entry in record["hostVariants"].items()},
                         {"pkey_mprotect": True, "pkey_alloc": True, "pkey_free": False})
        self.assertEqual(record["evidence"]["pkey_mprotect"]["profile:request"], 3)

    def test_arm64_has_no_x86_64_host_variant_calls(self):
        record, tables = self.generate("aarch64", {"startup": {"read": 1}, "request": {"read": 1}})
        self.assertEqual(record["hostVariants"], {})
        for call, number in self.protection_key_calls.items():
            for table in tables:
                self.assertNotIn(f"{number}\t# {call}", table)


if __name__ == '__main__':
    unittest.main()
