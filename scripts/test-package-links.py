#!/usr/bin/env python3

from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


CHECKER = Path(__file__).with_name("check-package-links.py")


class PackageLinksTest(unittest.TestCase):
    def make_stage(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        stage = Path(directory.name) / "package"
        (stage / "docs").mkdir(parents=True)
        (stage / "examples" / "durable-counter").mkdir(parents=True)
        (stage / "INSTALL.md").write_text("", encoding="utf-8")
        return stage

    def check_guide(self, markdown):
        stage = self.make_stage()
        (stage / "docs" / "durable-objects.md").write_text(markdown, encoding="utf-8")
        return subprocess.run([sys.executable, CHECKER, stage], capture_output=True, text=True)

    def rewrite_guides(self, stage, source):
        return subprocess.run(
            [sys.executable, CHECKER, stage, "--source-root", source, "--commit", "test-revision"],
            capture_output=True, text=True,
        )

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

    def test_packaged_guides_keep_external_fragments_and_local_navigation(self):
        stage = self.make_stage()
        source = stage.parent / "checkout"
        measurement = source / "docs" / "measurements" / "waiting routes" / "README.md"
        measurement.parent.mkdir(parents=True)
        measurement.write_text("# Receipt\n")
        markdown = (
            "[Report](../measurements/waiting%20routes/README.md#receipt)\n"
            "[Reference][report]\n\n[report]:\n  ../measurements/waiting%20routes/README.md#receipt\n"
            "[Quickstart](quickstart.md#setup)\n"
            "[Example](../../examples/durable-counter)\n"
            "```md\n[Literal](../measurements/waiting%20routes/README.md#receipt)\n```\n"
        )
        (stage / "INSTALL.md").write_text(markdown, encoding="utf-8")
        (stage / "docs" / "install.md").write_text(markdown, encoding="utf-8")
        (stage / "docs" / "quickstart.md").write_text("", encoding="utf-8")
        result = self.rewrite_guides(stage, source)
        self.assertEqual(result.returncode, 0, result.stderr)
        release_link = (
            "https://github.com/coworkerd/coworkerd/blob/test-revision/"
            "docs/measurements/waiting%20routes/README.md#receipt"
        )
        root_guide = (stage / "INSTALL.md").read_text(encoding="utf-8")
        docs_guide = (stage / "docs" / "install.md").read_text(encoding="utf-8")
        for guide in (root_guide, docs_guide):
            self.assertEqual(guide.count(release_link), 2)
            self.assertIn("[Literal](../measurements/waiting%20routes/README.md#receipt)", guide)
        self.assertIn("[Quickstart](docs/quickstart.md#setup)", root_guide)
        self.assertIn("[Quickstart](quickstart.md#setup)", docs_guide)
        self.assertIn("[Example](examples/durable-counter)", root_guide)
        self.assertIn("[Example](../examples/durable-counter)", docs_guide)

    def test_package_guard_rejects_a_missing_source_destination(self):
        stage = self.make_stage()
        source = stage.parent / "checkout"
        markdown = "[Missing](../measurements/unknown.md#receipt)\n"
        guide = stage / "docs" / "install.md"
        guide.write_text(markdown, encoding="utf-8")
        result = self.rewrite_guides(stage, source)
        self.assertEqual(result.returncode, 1)
        self.assertIn("docs/install.md: ../measurements/unknown.md#receipt is missing from the package", result.stderr)
        self.assertEqual(guide.read_text(encoding="utf-8"), markdown)


if __name__ == "__main__":
    unittest.main()
