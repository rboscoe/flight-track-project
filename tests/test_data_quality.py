"""Local sample-preparation tests. Run from the project root with unittest."""

import csv
import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

from scripts import prepare_sample as sample


class SampleTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.archive = Path(folder.name) / "input.zip"
        self.output = Path(folder.name) / "sample.csv"
        paths = patch.multiple(sample, ARCHIVE=self.archive, OUTPUT=self.output)
        paths.start()
        self.addCleanup(paths.stop)

    def write_csv(self, *rows):
        buffer = io.StringIO()
        csv.writer(buffer).writerows(rows)
        with ZipFile(self.archive, "w") as archive:
            archive.writestr("input.csv", buffer.getvalue())

    def test_missing_archive(self):
        with self.assertRaisesRegex(SystemExit, "Download"):
            sample.main()

    def test_corrupt_archive(self):
        self.archive.write_bytes(b"broken")
        with self.assertRaisesRegex(ValueError, "Invalid BTS ZIP"):
            sample.main()

    def test_ambiguous_archive(self):
        with ZipFile(self.archive, "w") as archive:
            archive.writestr("first.csv", "")
            archive.writestr("second.csv", "")
        with self.assertRaisesRegex(ValueError, "Expected one CSV"):
            sample.main()

    def test_missing_field(self):
        self.write_csv(sample.FIELDS[:-1])
        with self.assertRaisesRegex(ValueError, "Distance"):
            sample.main()

    def test_duplicate_header(self):
        self.write_csv(sample.FIELDS + ["Origin"])
        with self.assertRaisesRegex(ValueError, "Duplicate column"):
            sample.main()

    def test_malformed_csv(self):
        with ZipFile(self.archive, "w") as archive:
            archive.writestr("input.csv", '"unclosed')
        with self.assertRaisesRegex(ValueError, "Cannot read"):
            sample.main()

    def test_header_only(self):
        self.write_csv(sample.FIELDS)
        with self.assertRaisesRegex(ValueError, "at least 1,000"):
            sample.main()

    def test_invalid_input_preserves_previous_output(self):
        self.output.write_bytes(b"previous")
        self.write_csv(sample.FIELDS, [""])
        with self.assertRaisesRegex(ValueError, "column count at record 1"):
            sample.main()
        self.assertEqual(self.output.read_bytes(), b"previous")

    def test_wrong_month(self):
        self.write_csv(sample.FIELDS, ["2024-02-01"] + [""] * (len(sample.FIELDS) - 1))
        with self.assertRaisesRegex(ValueError, "January 2024 at record 1"):
            sample.main()


if __name__ == "__main__":
    unittest.main()
