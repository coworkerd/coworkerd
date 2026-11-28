#!/usr/bin/env python3

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


CHECKER = Path(__file__).with_name("check-package-links.py")


class PackageLinksTest(unittest.TestCase):
    def check_guide(self, markdown):
        with tempfile.TemporaryDirectory() as directory:
            stage = Path(directory) / "package"
            (stage / "docs").mkdir(parents=True)
            (stage / "examples" / "durable-counter").mkdir(parents=True)
            (stage / "INSTALL.md").write_text("", encoding="utf-8")
            (stage / "docs" / "durable-objects.md").write_text(markdown, encoding="utf-8")
            return subprocess.run([sys.executable, CHECKER, stage], capture_output=True, text=True)

    def test_reference_destination_on_next_line_within_package(self):
        result = self.check_guide("[Example][counter]\n\n[counter]:\n  ../examples/durable-counter\n")
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_reference_destination_on_next_line_outside_package(self):
        result = self.check_guide("[Example][counter]\n\n[counter]:\n  ../../examples/durable-counter\n")
        self.assertEqual(result.returncode, 1)
        self.assertIn("docs/durable-objects.md: ../../examples/durable-counter leaves the package", result.stderr)

    def test_reference_without_destination_before_fenced_block(self):
        result = self.check_guide("[Example][counter]\n\n[counter]:\n```\nsample\n```\nFurther text.\n")
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
