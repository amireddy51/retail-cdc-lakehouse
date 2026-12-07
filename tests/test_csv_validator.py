"""Independent tests for Bronze CSV structure and value preservation."""

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from src.csv_validator import parse_record, validate_csv


class TestCsvValidator(unittest.TestCase):

    COLUMNS = ("product_id", "product_name")

    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "products.csv"

    def validate(self, content):
        self.path.write_text(content, encoding="utf-8")
        return validate_csv(self.path, self.COLUMNS)

    def test_valid_records(self):
        cases = {
            "standard": "P001,Laptop",
            "quoted_comma": 'P001,"Laptop, Professional"',
            "escaped_quote": 'P001,"15"" Laptop"',
            "null_field": "P001,",
            "empty_string": 'P001,""',
        }

        for name, record in cases.items():
            with self.subTest(case=name):
                content = f"product_id,product_name\n{record}\n"
                self.assertEqual(self.validate(content), 1)

    def test_invalid_records(self):
        cases = {
            "missing_column": "P001",
            "extra_column": "P001,Laptop,Electronics",
            "unclosed_quote": 'P001,"Laptop',
            "unexpected_quote": 'P001,Lap"top',
            "multiline_field": 'P001,"Laptop\nProfessional"',
            "blank_record": "",
        }

        for name, record in cases.items():
            with self.subTest(case=name):
                content = f"product_id,product_name\n{record}\n"
                with self.assertRaises(ValueError):
                    self.validate(content)

    def test_invalid_header(self):
        with self.assertRaisesRegex(ValueError, "header mismatch"):
            self.validate("product_name,product_id\nLaptop,P001\n")

    def test_empty_file(self):
        with self.assertRaisesRegex(ValueError, "Empty source file"):
            self.validate("")

    def test_header_only(self):
        self.assertEqual(
            self.validate("product_id,product_name\n"), 0
        )

    def test_value_preservation(self):
        cases = (
            ("P001,", ("P001", None)),
            ('P002,""', ("P002", "")),
            ('P003," "', ("P003", " ")),
            ("P004,NULL", ("P004", "NULL")),
            ("P005,0", ("P005", "0")),
            (
                'P006,"Laptop, Professional"',
                ("P006", "Laptop, Professional"),
            ),
            ('P007,"15"" Laptop"', ("P007", '15" Laptop')),
            (",,", (None, None, None)),
            ('P008,"",', ("P008", "", None)),
            ("P009,,X", ("P009", None, "X")),
        )

        for record, expected in cases:
            with self.subTest(record=record):
                self.assertEqual(parse_record(record), expected)


if __name__ == "__main__":
    unittest.main()