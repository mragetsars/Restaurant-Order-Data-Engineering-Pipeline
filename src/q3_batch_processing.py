#!/usr/bin/env python3
"""Q3 Batch Processing Layer for the restaurant-ordering platform using PySpark.

Reads historical_data.json as newline-delimited JSON, applies the same Q2
validation rules, then produces all required batch analytics.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
from typing import Dict

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from pyspark_order_utils import add_order_timestamp, add_validation_columns, order_schema


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Restaurant-order Q3 batch analytics")
    parser.add_argument("--input", default="data/historical_data.json", help="Path to historical NDJSON file")
    parser.add_argument("--output", default="outputs/batch", help="Directory for CSV/JSON outputs")
    parser.add_argument("--top-n", type=int, default=20)
    parser.add_argument(
        "--include-invalid",
        action="store_true",
        help="Use every historical order. By default, only Q2-valid orders are used for analytics.",
    )
    return parser.parse_args()


def build_spark() -> SparkSession:
    spark = (
        SparkSession.builder.appName("RestaurantOrder-Q3-Batch-Analytics")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "8"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark


def clean_dir(path: str) -> None:
    if os.path.exists(path):
        shutil.rmtree(path)


def write_csv(df: DataFrame, path: str) -> None:
    clean_dir(path)
    df.coalesce(1).write.mode("overwrite").option("header", "true").csv(path)


def show_and_write(name: str, df: DataFrame, output_dir: str, rows: int = 20) -> None:
    print(f"\n===== {name} =====")
    df.show(rows, truncate=False)
    write_csv(df, os.path.join(output_dir, name))


def build_validation_summary(df: DataFrame) -> Dict[str, object]:
    summary_row = df.agg(
        F.count("*").alias("total_orders"),
        F.sum(F.when(F.col("is_valid"), 1).otherwise(0)).alias("valid_orders"),
        F.sum(F.when(~F.col("is_valid"), 1).otherwise(0)).alias("invalid_orders"),
    ).collect()[0]

    errors = (
        df.withColumn("error", F.explode_outer("error_reason"))
        .filter(F.col("error").isNotNull())
        .groupBy("error")
        .agg(F.count("*").alias("count"))
        .orderBy(F.desc("count"), F.asc("error"))
    )

    error_counts = {row["error"]: int(row["count"]) for row in errors.collect()}
    return {
        "total_orders": int(summary_row["total_orders"]),
        "valid_orders": int(summary_row["valid_orders"] or 0),
        "invalid_orders": int(summary_row["invalid_orders"] or 0),
        "error_counts": error_counts,
    }


def main() -> int:
    args = parse_args()
    os.makedirs(args.output, exist_ok=True)

    spark = build_spark()
    try:
        raw = spark.read.schema(order_schema()).json(args.input)
        enriched = add_order_timestamp(add_validation_columns(raw)).cache()

        validation_summary = build_validation_summary(enriched)
        with open(os.path.join(args.output, "validation_summary.json"), "w", encoding="utf-8") as f:
            json.dump(validation_summary, f, indent=2, ensure_ascii=False)
        print("\n===== validation_summary =====")
        print(json.dumps(validation_summary, indent=2, ensure_ascii=False))

        orders = enriched if args.include_invalid else enriched.filter(F.col("is_valid"))
        orders = orders.filter(F.col("order_ts").isNotNull()).cache()
        print(f"\nUsing {orders.count()} orders for analytics (include_invalid={args.include_invalid}).")

        item_lines = orders.withColumn("item", F.explode("items")).select(
            "order_id",
            "restaurant_id",
            "restaurant_name",
            "restaurant_city",
            "order_ts",
            F.col("item.food_item").alias("food_item"),
            F.coalesce(F.col("item.category"), F.lit("Unknown")).alias("category"),
            F.coalesce(F.col("item.unit_price"), F.lit(0.0)).alias("unit_price"),
            F.coalesce(F.col("item.quantity"), F.lit(0)).alias("quantity"),
        ).withColumn("line_revenue", F.col("unit_price") * F.col("quantity"))

        top_ordered_items = (
            item_lines.groupBy("food_item", "category")
            .agg(
                F.count("*").alias("line_item_count"),
                F.sum("quantity").cast("long").alias("total_quantity"),
                F.round(F.sum("line_revenue"), 2).alias("item_revenue"),
            )
            .orderBy(F.desc("total_quantity"), F.desc("line_item_count"), F.asc("food_item"))
        )
        show_and_write("top_ordered_items", top_ordered_items.limit(args.top_n), args.output, args.top_n)

        highest_revenue_restaurants = (
            orders.groupBy("restaurant_id", "restaurant_name")
            .agg(
                F.countDistinct("order_id").alias("order_count"),
                F.round(F.sum("order_price"), 2).alias("total_revenue"),
                F.round(F.avg("order_price"), 2).alias("avg_order_value"),
            )
            .orderBy(F.desc("total_revenue"), F.desc("order_count"), F.asc("restaurant_name"))
        )
        show_and_write("highest_revenue_restaurants", highest_revenue_restaurants.limit(args.top_n), args.output, args.top_n)

        order_channel_leaders = (
            orders.groupBy("restaurant_id", "restaurant_name")
            .agg(
                F.countDistinct("order_id").alias("total_orders"),
                F.sum(F.when(F.col("request_online") == True, 1).otherwise(0)).alias("online_orders"),
                F.sum(F.when(F.col("request_table") == True, 1).otherwise(0)).alias("dine_in_orders"),
            )
            .withColumn("online_share", F.round(F.col("online_orders") / F.col("total_orders"), 4))
            .withColumn("dine_in_share", F.round(F.col("dine_in_orders") / F.col("total_orders"), 4))
            .orderBy(F.desc("online_orders"), F.desc("dine_in_orders"), F.desc("total_orders"))
        )
        show_and_write("order_channel_leaders", order_channel_leaders.limit(args.top_n), args.output, args.top_n)

        hourly_order_patterns = (
            orders.withColumn("order_hour", F.hour("order_ts"))
            .groupBy("order_hour")
            .agg(F.countDistinct("order_id").alias("order_count"))
            .orderBy(F.asc("order_hour"))
        )
        show_and_write("hourly_order_patterns", hourly_order_patterns, args.output, 24)

        hourly_rows = hourly_order_patterns.collect()
        if hourly_rows:
            max_count = max(int(r["order_count"]) for r in hourly_rows)
            min_count = min(int(r["order_count"]) for r in hourly_rows)
            peak_hours = [int(r["order_hour"]) for r in hourly_rows if int(r["order_count"]) == max_count]
            off_peak_hours = [int(r["order_hour"]) for r in hourly_rows if int(r["order_count"]) == min_count]
        else:
            max_count = min_count = 0
            peak_hours = off_peak_hours = []

        peak_summary = {
            "peak_hours_utc": peak_hours,
            "peak_order_count": max_count,
            "off_peak_hours_utc": off_peak_hours,
            "off_peak_order_count": min_count,
        }
        with open(os.path.join(args.output, "peak_off_peak_summary.json"), "w", encoding="utf-8") as f:
            json.dump(peak_summary, f, indent=2, ensure_ascii=False)
        print("\n===== peak_off_peak_summary =====")
        print(json.dumps(peak_summary, indent=2, ensure_ascii=False))

        revenue_by_city = (
            orders.groupBy("restaurant_city")
            .agg(
                F.countDistinct("order_id").alias("order_count"),
                F.round(F.sum("order_price"), 2).alias("total_revenue"),
                F.round(F.avg("order_price"), 2).alias("avg_order_value"),
            )
            .orderBy(F.desc("total_revenue"), F.desc("order_count"), F.asc("restaurant_city"))
        )
        show_and_write("revenue_by_city", revenue_by_city.limit(args.top_n), args.output, args.top_n)

        city_item_counts = (
            item_lines.groupBy("restaurant_city", "food_item", "category")
            .agg(
                F.sum("quantity").cast("long").alias("total_quantity"),
                F.countDistinct("order_id").alias("order_count"),
                F.round(F.sum("line_revenue"), 2).alias("item_revenue"),
            )
        )
        city_window = Window.partitionBy("restaurant_city").orderBy(
            F.desc("total_quantity"), F.desc("order_count"), F.asc("food_item")
        )
        regional_favorite_foods = (
            city_item_counts.withColumn("rank", F.row_number().over(city_window))
            .filter(F.col("rank") == 1)
            .drop("rank")
            .orderBy(F.asc("restaurant_city"))
        )
        show_and_write("regional_favorite_foods", regional_favorite_foods, args.output, 200)

        print(f"\nAll batch outputs written under: {os.path.abspath(args.output)}")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main())
