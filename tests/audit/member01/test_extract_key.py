"""Member01 Producer key extraction regression tests."""

import csv
import unittest

from ingestion import producer as p


class TestExtractKey(unittest.TestCase):

    def test_key_extraction(self):
        headers = ["city", "cell_id", "load"]

        cases = [
            ("VALID_JSON",
             b'{"cell_id":"CELL-101"}',
             "cdr", None, b"CELL-101"),

            ("MISSING_CELL_ID",
             b'{"event_id":"EVT-001"}',
             "cdr", None, b"__unkeyed__"),

            ("BROKEN_JSON",
             b'{"cell_id":',
             "fixture", None, b"__unkeyed__"),

            ("EMPTY_CELL_ID",
             b'{"cell_id":""}',
             "cdr", None, b"__unkeyed__"),

            ("NORMAL_CSV",
             b'Tehran,CELL-101,80',
             "telemetry", headers, b"CELL-101"),

            ("QUOTED_CSV",
             b'"Tehran, Iran",CELL-101,80',
             "telemetry", headers, b"CELL-101"),

            ("QUOTED_CELL_ID",
             b'Tehran,"CELL-101",80',
             "telemetry", headers, b"CELL-101"),

            ("ESCAPED_QUOTE",
             b'"City ""A""",CELL-101,80',
             "telemetry", headers, b"CELL-101"),

            ("MALFORMED_CSV",
             b'"Tehran,CELL-101,80',
             "telemetry", headers, b"__unkeyed__"),

            ("EMPTY_CSV_KEY",
             b'Tehran,,80',
             "telemetry", headers, b"__unkeyed__"),

            ("MISSING_CSV_COLUMN",
             b'Tehran',
             "telemetry", headers, b"__unkeyed__"),

            ("QUOTED_HEADER",
             b'Tehran,CELL-101,80',
             "telemetry",
             next(csv.reader(
                 ['"city","cell_id","load"'],
                 strict=True
             )),
             b"CELL-101"),
        ]

        for name, line, source, cols, expected in cases:
            with self.subTest(case=name):
                actual = p.extract_key(line, source, cols)
                self.assertEqual(actual, expected)
                print(name + ": PASS")


if __name__ == "__main__":
    unittest.main(verbosity=2)
