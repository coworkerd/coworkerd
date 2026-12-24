from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from release_notes import check_links, LIMIT, PLACEHOLDER, render


class ReleaseNotes(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        (self.root / "cli").mkdir()
        (self.root / "cli/package.json").write_text('{"version":"1.2.3"}')
        self.notes = self.root / "docs/releases/1.2.3.md"
        self.notes.parent.mkdir(parents=True)

    def test_requires_file_and_matching_version(self):
        with self.assertRaises(FileNotFoundError):
            render(self.root, "1.2.3", PLACEHOLDER)
        self.notes.write_text(" ")
        with self.assertRaisesRegex(ValueError, "empty"):
            render(self.root, "1.2.3", PLACEHOLDER)
        with self.assertRaisesRegex(ValueError, "cli/package"):
            render(self.root, "1.2.4", PLACEHOLDER)

    def test_limit_includes_actual_image_text(self):
        self.notes.write_text("a")
        extra = len(render(self.root, "1.2.3", PLACEHOLDER)) - 1
        self.notes.write_text("a" * (LIMIT - extra - 1))
        index = "sha256:" + "a" * 64
        body = render(self.root, "1.2.3", index)
        self.assertEqual(body.count(index), 2)
        self.assertEqual(len(body), LIMIT - 1)
        self.notes.write_text("a" * (LIMIT - extra))
        with self.assertRaisesRegex(ValueError, "125000"):
            render(self.root, "1.2.3", PLACEHOLDER)

    def test_future_tag_and_external_links(self):
        self.notes.write_text("# Example 1.2.3\n")
        path = "https://github.com/coworkerd/coworkerd/blob/v1.2.3/docs/releases/1.2.3.md"
        remote = "https://example.org/guide"
        checked = []
        text = (f"[future]({path}#example-123)\n[external]({remote}#one)\n[reference]: {remote}#two\n"
                "```\n[ignored](bad)\n```\n")
        check_links(self.root, "1.2.3", text, checked.append)
        self.assertEqual(checked, [remote])
        for link in (path + "#missing", path + "-missing"):
            with self.assertRaisesRegex(ValueError, "missing"):
                check_links(self.root, "1.2.3", f"[broken]({link})", checked.append)

        def unavailable(url):
            raise RuntimeError(url)

        with self.assertRaisesRegex(RuntimeError, remote):
            check_links(self.root, "1.2.3", text, unavailable)


if __name__ == "__main__":
    unittest.main()
