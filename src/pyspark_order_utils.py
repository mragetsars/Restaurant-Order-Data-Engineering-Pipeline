"""Shared PySpark schemas and transformations for the restaurant-ordering platform order data."""

from __future__ import annotations

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


def order_schema() -> StructType:
    return StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("user_id", StringType(), True),
            StructField("restaurant_id", IntegerType(), True),
            StructField("restaurant_name", StringType(), True),
            StructField("restaurant_city", StringType(), True),
            StructField("cuisines", ArrayType(StringType()), True),
            StructField("phone_number", StringType(), True),
            StructField("request_online", BooleanType(), True),
            StructField("request_table", BooleanType(), True),
            StructField("order_time", StringType(), True),
            StructField(
                "items",
                ArrayType(
                    StructType(
                        [
                            StructField("food_item", StringType(), True),
                            StructField("category", StringType(), True),
                            StructField("unit_price", DoubleType(), True),
                            StructField("quantity", IntegerType(), True),
                        ]
                    )
                ),
                True,
            ),
            StructField("order_price", DoubleType(), True),
        ]
    )


def add_order_timestamp(df: DataFrame, source_col: str = "order_time") -> DataFrame:
    """Parse ISO-8601 UTC order_time and add order_ts timestamp column."""
    return df.withColumn(
        "order_ts",
        F.to_timestamp(F.regexp_replace(F.col(source_col), "Z$", "+00:00")),
    )


def add_validation_columns(df: DataFrame) -> DataFrame:
    """Add computed_price, validation booleans, error_reason, and is_valid.

    This mirrors the Q2 stateless rules entirely in Spark expressions so the
    historical batch layer can optionally filter exactly the same way the live
    ingestion layer does.
    """
    computed_price_expr = """
        aggregate(
            items,
            CAST(0.0 AS DOUBLE),
            (acc, x) -> acc
                + coalesce(x.unit_price, CAST(0.0 AS DOUBLE))
                * coalesce(CAST(x.quantity AS DOUBLE), CAST(0.0 AS DOUBLE))
        )
    """

    validated = (
        df.withColumn("computed_price", F.round(F.coalesce(F.expr(computed_price_expr), F.lit(0.0)), 2))
        .withColumn(
            "phone_valid",
            F.coalesce(
                F.col("phone_number").startswith("+91") | F.col("phone_number").startswith("080"),
                F.lit(False),
            ),
        )
        .withColumn(
            "mode_valid",
            ~(
                F.coalesce(F.col("request_online"), F.lit(False))
                & F.coalesce(F.col("request_table"), F.lit(False))
            ),
        )
        .withColumn(
            "price_valid",
            F.coalesce(F.abs(F.round(F.col("order_price"), 2) - F.col("computed_price")) <= F.lit(0.01), F.lit(False)),
        )
    )

    return (
        validated.withColumn(
            "error_reason",
            F.expr(
                """
                filter(array(
                    CASE WHEN NOT phone_valid THEN 'INVALID_PHONE' END,
                    CASE WHEN NOT mode_valid THEN 'ORDER_MODE_CONFLICT' END,
                    CASE WHEN NOT price_valid THEN 'PRICE_MISMATCH' END
                ), x -> x IS NOT NULL)
                """
            ),
        ).withColumn("is_valid", F.size(F.col("error_reason")) == 0)
    )


def parse_kafka_value_json(kafka_df: DataFrame) -> DataFrame:
    """Parse Kafka `value` JSON bytes into typed order columns."""
    raw = kafka_df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_json"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
    )
    parsed = raw.withColumn("order", F.from_json(F.col("raw_json"), order_schema()))
    return parsed.select("kafka_key", "raw_json", "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp", "order.*")
