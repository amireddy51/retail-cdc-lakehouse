"""Independent tests for schema-driven source type validation."""

import unittest
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    TimestampType,
    StructType,
    StructField,
)

from src.bronze_schemas import PRODUCT_SCHEMA
from src.type_validator import valid_type, validate_and_cast


class TestTypeValidator(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = SparkSession.builder.getOrCreate()

    def assert_validity(self, data_type, cases):
        results = (
            self.spark.createDataFrame(
                cases, "raw_value STRING, expected BOOLEAN"
            )
            .withColumn(
                "actual",
                valid_type(F.col("raw_value"), data_type),
            )
            .filter(
                ~F.col("actual").eqNullSafe(F.col("expected"))
            )
            .limit(10)
            .collect()
        )

        self.assertFalse(
            results,
            f"{data_type.simpleString()} validation failures: {results}",
        )

    def test_string(self):
        self.assert_validity(StringType(), [
            (None, True),
            ("", True),
            (" ", True),
            ("NULL", True),
            ("Product A", True),
        ])

    def test_decimal(self):
        self.assert_validity(DecimalType(18, 2), [
            ("100.50", True),
            ("100", True),
            ("-25.00", True),
            ("0.00", True),
            ("9999999999999999.99", True),
            ("10000000000000000.00", False),
            ("100.123", False),
            ("ABC", False),
            ("", False),
            (None, True),
        ])

    def test_integer(self):
        self.assert_validity(IntegerType(), [
            ("10", True),
            ("0", True),
            ("-1", True),
            ("2147483647", True),
            ("-2147483648", True),
            ("2147483648", False),
            ("-2147483649", False),
            ("10.5", False),
            ("ABC", False),
            (None, True),
        ])

    def test_bigint(self):
        self.assert_validity(LongType(), [
            ("2001", True),
            ("9223372036854775807", True),
            ("-9223372036854775808", True),
            ("9223372036854775808", False),
            ("-9223372036854775809", False),
            ("10.5", False),
            (None, True),
        ])

    def test_date(self):
        self.assert_validity(DateType(), [
            ("2026-01-01", True),
            ("2024-02-29", True),
            ("2026-02-29", False),
            ("2026-02-30", False),
            ("2026-13-01", False),
            ("2026-1-1", False),
            ("", False),
            (None, True),
        ])

    def test_timestamp(self):
        self.assert_validity(TimestampType(), [
            ("2026-01-01T10:30:00Z", True),
            ("2026-01-01T10:30:00+00:00", True),
            ("2026-01-01T10:30:00.123456Z", True),
            ("2026-01-01T10:30:00.1234567Z", False),
            ("2026-01-01T10:30:00", False),
            ("2026-01-01T10:30:00+05:30", False),
            ("2026-02-30T10:30:00Z", False),
            ("2026-01-01T25:30:00Z", False),
            (None, True),
        ])

    def test_boolean(self):
        self.assert_validity(BooleanType(), [
            ("true", True),
            ("false", True),
            ("TRUE", False),
            ("yes", False),
            ("1", False),
            ("", False),
            (None, True),
        ])

    def test_valid_conversion(self):
        raw_schema = StructType([
            StructField(field.name, StringType(), True)
            for field in PRODUCT_SCHEMA.fields
        ])

        raw_df = self.spark.createDataFrame(
            [
                ("P001", "Laptop", "Electronics", "100.50", "true"),
                ("P002", "", None, "-25.00", "false"),
                ("P003", " ", "NULL", None, None),
            ],
            schema=raw_schema,
        )

        result = validate_and_cast(raw_df, PRODUCT_SCHEMA)

        expected = [
            ("P001", "Laptop", "Electronics", Decimal("100.50"), True),
            ("P002", "", None, Decimal("-25.00"), False),
            ("P003", " ", "NULL", None, None),
        ]

        actual = [tuple(row) for row in result.collect()]

        self.assertEqual(result.schema, PRODUCT_SCHEMA)
        self.assertCountEqual(actual, expected)

    def test_invalid_batch_rejection(self):
        raw_schema = StructType([
            StructField(field.name, StringType(), True)
            for field in PRODUCT_SCHEMA.fields
        ])

        raw_df = self.spark.createDataFrame(
            [
                ("P001", "Laptop", "Electronics", "100.50", "true"),
                ("P002", "Monitor", "Electronics", "100.123", "true"),
            ],
            schema=raw_schema,
        )

        with self.assertRaisesRegex(ValueError, "unit_price"):
            validate_and_cast(raw_df, PRODUCT_SCHEMA)

    def test_column_mismatch(self):
        raw_df = self.spark.createDataFrame(
            [("P001", "Laptop")],
            schema="product_id STRING, product_name STRING",
        )

        with self.assertRaisesRegex(ValueError, "Source columns"):
            validate_and_cast(raw_df, PRODUCT_SCHEMA)


if __name__ == "__main__":
    unittest.main()