"""Schema-driven source data-type validation."""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructType,
    TimestampType,
)


def valid_type(column: Column, data_type) -> Column:
    """Return whether a raw source value satisfies its target type."""

    if isinstance(data_type, StringType):
        return F.lit(True)

    converted = column.try_cast(data_type)

    if isinstance(data_type, DecimalType):
        integer_digits = data_type.precision - data_type.scale
        pattern = (
            rf"^[+-]?[0-9]{{1,{integer_digits}}}"
            rf"(\.[0-9]{{1,{data_type.scale}}})?\z"
        )
        valid = column.rlike(pattern)

    elif isinstance(data_type, (IntegerType, LongType)):
        valid = column.rlike(r"^[+-]?[0-9]+\z")

    elif isinstance(data_type, DateType):
        valid = column.rlike(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}\z")

    elif isinstance(data_type, TimestampType):
        valid = column.rlike(
            r"^[0-9]{4}-[0-9]{2}-[0-9]{2}"
            r"T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]"
            r"(\.[0-9]{1,6})?(Z|\+00:00)\z"
        )

    elif isinstance(data_type, BooleanType):
        valid = column.isin("true", "false")

    else:
        raise TypeError(f"Unsupported source type: {data_type}")

    return column.isNull() | (valid & converted.isNotNull())


def validate_and_cast(
    df: DataFrame,
    schema: StructType,
) -> DataFrame:
    """Validate source types and reject incompatible values."""

    if df.columns != schema.fieldNames():
        raise ValueError("Source columns do not match target schema.")

    invalid_fields = [
        F.when(
            ~valid_type(F.col(field.name), field.dataType),
            F.lit(field.name),
        )
        for field in schema.fields
    ]

    validated_df = df.withColumn(
        "_invalid_fields",
        F.concat_ws(", ", *invalid_fields),
    )

    invalid_records = (
        validated_df
        .filter(F.col("_invalid_fields") != "")
        .select("_invalid_fields")
        .limit(1)
        .collect()
    )

    if invalid_records:
        raise ValueError(
            "Source data-type validation failed. "
            f"Invalid fields: {invalid_records[0]['_invalid_fields']}"
        )

    return df.select(
        *[
            F.col(field.name)
            .cast(field.dataType)
            .alias(field.name)
            for field in schema.fields
        ]
    )