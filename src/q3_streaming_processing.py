#!/usr/bin/env python3
"""Q3 Spark Structured Streaming layer for the restaurant-ordering platform.

Default input is the validated Kafka topic `restaurant.valid`, produced by the Q2
validator. The application runs four independent streaming queries:
1) geographical-impossibility fraud alerts
2) velocity/spam fraud alerts
3) item-category revenue metrics
4) cuisine-level AOV metrics

All queries use checkpoint directories for fault tolerance.
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
import time
from typing import List

from pyspark.sql import DataFrame, SparkSession, functions as F

from pyspark_order_utils import add_order_timestamp, add_validation_columns, parse_kafka_value_json


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Restaurant-order Q3 Spark Streaming analytics")
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BROKER", "localhost:9092"))
    parser.add_argument("--input-topic", default=os.getenv("STREAM_INPUT_TOPIC", "restaurant.valid"))
    parser.add_argument("--fraud-topic", default=os.getenv("FRAUD_TOPIC", "restaurant.fraud_alerts"))
    parser.add_argument("--revenue-topic", default=os.getenv("REVENUE_TOPIC", "restaurant.analytics.cuisine_revenue"))
    parser.add_argument("--aov-topic", default=os.getenv("AOV_TOPIC", "restaurant.analytics.cuisine_aov"))
    parser.add_argument("--checkpoint-dir", default=os.getenv("CHECKPOINT_DIR", "checkpoints/q3_streaming"))
    parser.add_argument("--starting-offsets", default=os.getenv("STARTING_OFFSETS", "latest"), choices=["earliest", "latest"])
    parser.add_argument("--trigger", default=os.getenv("STREAM_TRIGGER", "20 seconds"))
    parser.add_argument("--watermark", default=os.getenv("STREAM_WATERMARK", "2 hours"))
    parser.add_argument("--top-n", type=int, default=int(os.getenv("STREAM_TOP_N", "20")))
    parser.add_argument("--duration-seconds", type=int, default=0, help="Stop automatically after N seconds; 0 means run forever.")
    parser.add_argument("--clean-checkpoints", action="store_true", help="Delete checkpoint-dir before start; useful only for demos.")
    parser.add_argument("--console", action="store_true", help="Also print parsed valid orders to the console for demonstration.")
    parser.add_argument("--log-level", default=os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return parser.parse_args()


def build_spark(args: argparse.Namespace) -> SparkSession:
    spark = (
        SparkSession.builder.appName("RestaurantOrder-Q3-Structured-Streaming")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "8"))
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel(args.log_level)
    return spark


def as_json_kafka_df(df: DataFrame, key_cols: List[str], payload_cols: List) -> DataFrame:
    key_expr = F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("")) for c in key_cols]), 256)
    return df.select(key_expr.alias("key"), F.to_json(F.struct(*payload_cols)).alias("value"))


def write_batch_to_kafka(batch_df: DataFrame, bootstrap_servers: str, topic: str) -> None:
    if batch_df.rdd.isEmpty():
        return
    (
        batch_df.select(F.col("key").cast("string").alias("key"), F.col("value").cast("string").alias("value"))
        .write.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("topic", topic)
        .save()
    )


def start_alert_sink(alerts: DataFrame, args: argparse.Namespace, query_name: str):
    checkpoint = os.path.join(args.checkpoint_dir, query_name)

    def foreach_batch(batch_df: DataFrame, epoch_id: int) -> None:
        out = as_json_kafka_df(
            batch_df.withColumn("epoch_id", F.lit(epoch_id)),
            key_cols=["alert_type", "user_id", "window_start", "window_end"],
            payload_cols=[
                F.col("alert_type"),
                F.col("user_id"),
                F.col("window_start"),
                F.col("window_end"),
                F.col("order_count"),
                F.col("cities"),
                F.col("sample_order_ids"),
                F.col("reason"),
                F.col("epoch_id"),
                F.current_timestamp().cast("string").alias("emitted_at_utc"),
            ],
        )
        write_batch_to_kafka(out, args.bootstrap_servers, args.fraud_topic)

    return (
        alerts.writeStream.queryName(query_name)
        .outputMode("update")
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=args.trigger)
        .foreachBatch(foreach_batch)
        .start()
    )


def start_metric_sink(metrics: DataFrame, args: argparse.Namespace, query_name: str, topic: str, metric_type: str, order_by: str):
    checkpoint = os.path.join(args.checkpoint_dir, query_name)

    def foreach_batch(batch_df: DataFrame, epoch_id: int) -> None:
        if batch_df.rdd.isEmpty():
            return
        limited = (
            batch_df.orderBy(F.desc(order_by), F.asc("cuisine"))
            .limit(args.top_n)
            .withColumn("metric_type", F.lit(metric_type))
            .withColumn("epoch_id", F.lit(epoch_id))
        )
        metric_columns = [
            F.col(c)
            for c in limited.columns
            if c not in {"metric_type", "window_start", "window_end", "cuisine", "order_count", "epoch_id"}
        ]
        out = as_json_kafka_df(
            limited,
            key_cols=["metric_type", "cuisine", "window_start", "window_end"],
            payload_cols=[
                F.col("metric_type"),
                F.col("window_start"),
                F.col("window_end"),
                F.col("cuisine"),
                F.col("order_count"),
                *metric_columns,
                F.col("epoch_id"),
                F.current_timestamp().cast("string").alias("emitted_at_utc"),
            ],
        )
        write_batch_to_kafka(out, args.bootstrap_servers, topic)

    return (
        metrics.writeStream.queryName(query_name)
        .outputMode("update")
        .option("checkpointLocation", checkpoint)
        .trigger(processingTime=args.trigger)
        .foreachBatch(foreach_batch)
        .start()
    )


def main() -> int:
    args = parse_args()
    if args.clean_checkpoints and os.path.exists(args.checkpoint_dir):
        shutil.rmtree(args.checkpoint_dir)
    os.makedirs(args.checkpoint_dir, exist_ok=True)

    spark = build_spark(args)

    kafka_raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.input_topic)
        .option("startingOffsets", args.starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed = parse_kafka_value_json(kafka_raw)
    # Reading from restaurant.valid should already be clean, but this safeguard keeps the
    # stream correct even if the input topic is changed to restaurant.order for testing.
    valid_orders = (
        add_order_timestamp(add_validation_columns(parsed))
        .filter(F.col("is_valid") & F.col("order_ts").isNotNull())
        .withWatermark("order_ts", args.watermark)
    )

    queries = []

    # 1) Fraud: same user in >1 city within a 30-minute simulation/event-time window.
    # Spark Structured Streaming does not support exact distinct aggregations such as
    # countDistinct() on streaming DataFrames.  We therefore detect the condition with
    # deterministic streaming-safe min/max city values: if min_city != max_city, at
    # least two different cities appeared in the window.
    geo_alerts = (
        valid_orders.groupBy(F.window("order_ts", "30 minutes", "5 minutes"), "user_id")
        .agg(
            F.count("order_id").alias("order_count"),
            F.min("restaurant_city").alias("min_city"),
            F.max("restaurant_city").alias("max_city"),
            F.min("order_id").alias("first_sample_order_id"),
            F.max("order_id").alias("last_sample_order_id"),
        )
        .filter(F.col("min_city") != F.col("max_city"))
        .withColumn("cities", F.array_distinct(F.array(F.col("min_city"), F.col("max_city"))))
        .withColumn("sample_order_ids", F.array_distinct(F.array(F.col("first_sample_order_id"), F.col("last_sample_order_id"))))
        .select(
            F.lit("GEOGRAPHICAL_IMPOSSIBILITY").alias("alert_type"),
            F.col("user_id"),
            F.col("window.start").cast("string").alias("window_start"),
            F.col("window.end").cast("string").alias("window_end"),
            F.col("order_count"),
            F.col("cities"),
            F.col("sample_order_ids"),
            F.concat(
                F.lit("User ordered from multiple cities within 30 simulated minutes: "),
                F.array_join(F.col("cities"), ", "),
            ).alias("reason"),
        )
    )
    queries.append(start_alert_sink(geo_alerts, args, "fraud_geo_impossibility"))

    # 2) Fraud: >5 successful orders by one user within a 60-minute simulation/event-time window.
    velocity_alerts = (
        valid_orders.groupBy(F.window("order_ts", "60 minutes", "10 minutes"), "user_id")
        .agg(
            F.count("order_id").alias("order_count"),
            F.min("restaurant_city").alias("min_city"),
            F.max("restaurant_city").alias("max_city"),
            F.min("order_id").alias("first_sample_order_id"),
            F.max("order_id").alias("last_sample_order_id"),
        )
        .filter(F.col("order_count") > 5)
        .withColumn("cities", F.array_distinct(F.array(F.col("min_city"), F.col("max_city"))))
        .withColumn("sample_order_ids", F.array_distinct(F.array(F.col("first_sample_order_id"), F.col("last_sample_order_id"))))
        .select(
            F.lit("VELOCITY_ORDER_SPAM").alias("alert_type"),
            F.col("user_id"),
            F.col("window.start").cast("string").alias("window_start"),
            F.col("window.end").cast("string").alias("window_end"),
            F.col("order_count"),
            F.col("cities"),
            F.col("sample_order_ids"),
            F.concat(
                F.lit("User placed "),
                F.col("order_count").cast("string"),
                F.lit(" orders within 60 simulated minutes."),
            ).alias("reason"),
        )
    )
    queries.append(start_alert_sink(velocity_alerts, args, "fraud_velocity_order_spam"))

    # 3) Operational analytics: top revenue by item category/cuisine.
    # `valid_orders` already has the event-time watermark.  Do NOT call
    # withWatermark() again on derived streaming DataFrames; Spark 3.5 rejects
    # redefining the watermark for downstream stateful operations.
    item_lines = (
        valid_orders.withColumn("item", F.explode("items"))
        .select(
            "order_id",
            "order_ts",
            F.coalesce(F.col("item.category"), F.lit("Unknown")).alias("cuisine"),
            F.coalesce(F.col("item.quantity"), F.lit(0)).alias("quantity"),
            (F.coalesce(F.col("item.unit_price"), F.lit(0.0)) * F.coalesce(F.col("item.quantity"), F.lit(0))).alias("line_revenue"),
        )
        .filter(F.col("cuisine").isNotNull())
    )

    cuisine_revenue = (
        item_lines.groupBy(F.window("order_ts", "1 minute", "20 seconds"), "cuisine")
        .agg(
            F.count("order_id").alias("order_count"),
            F.round(F.sum("line_revenue"), 2).alias("total_revenue"),
            F.sum("quantity").cast("long").alias("items_sold"),
            F.round(F.avg("line_revenue"), 2).alias("avg_line_value"),
        )
        .select(
            F.col("window.start").cast("string").alias("window_start"),
            F.col("window.end").cast("string").alias("window_end"),
            "cuisine",
            "order_count",
            "total_revenue",
            "items_sold",
            "avg_line_value",
        )
    )
    queries.append(start_metric_sink(cuisine_revenue, args, "op_analytics_cuisine_revenue", args.revenue_topic, "CUISINE_REVENUE_WINDOW", "total_revenue"))

    # 4) Operational analytics: average order value per restaurant cuisine.
    order_cuisines = (
        valid_orders.withColumn("cuisine", F.explode(F.array_distinct("cuisines")))
        .select("order_id", "order_ts", "cuisine", "order_price")
        .filter(F.col("cuisine").isNotNull())
    )

    cuisine_aov = (
        order_cuisines.groupBy(F.window("order_ts", "1 minute", "20 seconds"), "cuisine")
        .agg(
            F.count("order_id").alias("order_count"),
            F.round(F.avg("order_price"), 2).alias("avg_order_value"),
            F.round(F.sum("order_price"), 2).alias("gross_order_value"),
        )
        .select(
            F.col("window.start").cast("string").alias("window_start"),
            F.col("window.end").cast("string").alias("window_end"),
            "cuisine",
            "order_count",
            "avg_order_value",
            "gross_order_value",
        )
    )
    queries.append(start_metric_sink(cuisine_aov, args, "op_analytics_cuisine_aov", args.aov_topic, "CUISINE_AOV_WINDOW", "avg_order_value"))

    if args.console:
        console_query = (
            valid_orders.select("order_id", "user_id", "restaurant_city", "order_time", "order_price")
            .writeStream.queryName("debug_valid_orders_console")
            .format("console")
            .option("truncate", "false")
            .outputMode("append")
            .trigger(processingTime=args.trigger)
            .option("checkpointLocation", os.path.join(args.checkpoint_dir, "debug_valid_orders_console"))
            .start()
        )
        queries.append(console_query)

    print("Streaming queries started:")
    for query in queries:
        print(f"  - {query.name}: {query.id}")
    print(f"Input topic: {args.input_topic}")
    print(f"Fraud alerts topic: {args.fraud_topic}")
    print(f"Revenue topic: {args.revenue_topic}")
    print(f"AOV topic: {args.aov_topic}")
    print(f"Checkpoints: {os.path.abspath(args.checkpoint_dir)}")

    def stop_queries() -> None:
        print("Stopping streaming queries gracefully...")
        for query in queries:
            try:
                if query.isActive:
                    print(f"  - stopping {query.name}")
                    query.stop()
            except Exception as exc:  # best-effort cleanup during interpreter/JVM shutdown
                print(f"  - warning: could not stop {getattr(query, 'name', '<unknown>')}: {exc}")
        try:
            spark.stop()
        except Exception as exc:  # best-effort cleanup only
            print(f"  - warning: Spark stop raised: {exc}")

    try:
        if args.duration_seconds > 0:
            deadline = time.time() + args.duration_seconds
            while time.time() < deadline:
                for query in queries:
                    exc = query.exception()
                    if exc is not None:
                        raise RuntimeError(f"Streaming query {query.name} failed: {exc}")
                time.sleep(1.0)
            return 0

        # Poll from Python instead of blocking inside spark.streams.awaitAnyTermination().
        # This makes Ctrl+C shutdown clean in local WSL/terminal demos and avoids noisy
        # Py4J re-entrant signal errors during JVM cancellation.
        while True:
            for query in queries:
                exc = query.exception()
                if exc is not None:
                    raise RuntimeError(f"Streaming query {query.name} failed: {exc}")
            time.sleep(2.0)

    except KeyboardInterrupt:
        print("Received Ctrl+C. Shutting down Spark streaming application...")
        return 0
    finally:
        stop_queries()


if __name__ == "__main__":
    sys.exit(main())
