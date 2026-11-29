#!/usr/bin/env python3
"""Check the steady-state boundary in launcher traces."""

import unittest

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


if __name__ == '__main__':
    unittest.main()
