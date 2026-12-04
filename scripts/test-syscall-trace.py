#!/usr/bin/env python3
"""Check the steady-state boundary in launcher traces."""

from pathlib import Path
import runpy
import unittest

from syscall_trace import launcher_steady_start

check_protection_key_coverage = runpy.run_path(str(Path(__file__).with_name('summarise-kernel-profile.py')))[
    'check_protection_key_coverage']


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


class ProtectionKeyCoverageTest(unittest.TestCase):
    def test_all_process_classes_cover_both_phases(self):
        processes = [
            {'processClass': role, 'counts': {phase: {'pkey_mprotect': 1}}}
            for role in ('ordinary', 'quarantine', 'durable')
            for phase in ('startup', 'syscall-requests')
        ]
        check_protection_key_coverage(processes)
        with self.assertRaisesRegex(ValueError, 'durable steady'):
            check_protection_key_coverage(processes[:-1])

    def test_failed_key_allocations_do_not_cover_the_call(self):
        processes = [
            {'processClass': role, 'counts': {'startup': {'pkey_alloc': 1}},
             'errors': {'startup': {'pkey_alloc ENOSPC': 1}}}
            for role in ('ordinary', 'quarantine', 'durable')
        ]
        with self.assertRaisesRegex(ValueError, 'durable startup, durable steady'):
            check_protection_key_coverage(processes)


if __name__ == '__main__':
    unittest.main()
