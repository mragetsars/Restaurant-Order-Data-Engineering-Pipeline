#!/usr/bin/env python3
"""Create all Kafka topics used by the restaurant order data-engineering pipeline.

This script intentionally waits and retries because local Docker/KRaft Kafka often
needs a few seconds after `docker compose up -d kafka` before it can serve
metadata requests.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from typing import List, Set

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

DEFAULT_TOPICS = [
    "restaurant.order",
    "restaurant.valid",
    "restaurant.error_log",
    "restaurant.fraud_alerts",
    "restaurant.analytics.cuisine_revenue",
    "restaurant.analytics.cuisine_aov",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Create restaurant-order Kafka topics")
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BROKER", "localhost:9092"))
    parser.add_argument("--partitions", type=int, default=int(os.getenv("KAFKA_TOPIC_PARTITIONS", "3")))
    parser.add_argument("--replication-factor", type=int, default=int(os.getenv("KAFKA_REPLICATION_FACTOR", "1")))
    parser.add_argument("--wait-seconds", type=int, default=int(os.getenv("KAFKA_WAIT_SECONDS", "90")))
    parser.add_argument("--retry-interval", type=float, default=float(os.getenv("KAFKA_RETRY_INTERVAL", "5")))
    parser.add_argument("topics", nargs="*", default=DEFAULT_TOPICS)
    return parser.parse_args()


def wait_for_broker(admin: AdminClient, wait_seconds: int, retry_interval: float) -> Set[str]:
    deadline = time.time() + wait_seconds
    last_error: Exception | None = None

    while time.time() <= deadline:
        try:
            metadata = admin.list_topics(timeout=10)
            print(f"Kafka broker is reachable. Existing topic count: {len(metadata.topics)}")
            return set(metadata.topics.keys())
        except KafkaException as exc:
            last_error = exc
            print(
                f"Kafka broker is not ready yet; retrying in {retry_interval:g}s... ({exc})",
                file=sys.stderr,
            )
            time.sleep(retry_interval)

    raise RuntimeError(
        "Kafka broker did not become reachable. Make sure the Kafka container is running "
        "and listening on the configured bootstrap server. Useful checks: "
        "`docker compose ps`, `docker logs restaurant-kafka --tail 100`, and "
        "`docker pull apache/kafka:3.7.0` if the image was not downloaded successfully."
    ) from last_error


def create_topics(
    admin: AdminClient,
    existing: Set[str],
    topics: List[str],
    partitions: int,
    replication_factor: int,
) -> None:
    new_topics = [
        NewTopic(topic, num_partitions=partitions, replication_factor=replication_factor)
        for topic in topics
        if topic not in existing
    ]

    if not new_topics:
        print("All requested topics already exist.")
        return

    futures = admin.create_topics(new_topics)
    failures = 0
    for topic, future in futures.items():
        try:
            future.result()
            print(f"Created topic: {topic}")
        except Exception as exc:  # TopicAlreadyExists and broker-side errors are surfaced here.
            failures += 1
            print(f"Failed to create topic {topic}: {exc}", file=sys.stderr)

    if failures:
        raise RuntimeError(f"Failed to create {failures} topic(s).")


def main() -> int:
    args = parse_args()
    admin = AdminClient({"bootstrap.servers": args.bootstrap_servers})

    try:
        existing = wait_for_broker(admin, args.wait_seconds, args.retry_interval)
        create_topics(admin, existing, args.topics, args.partitions, args.replication_factor)
    except Exception as exc:
        print(f"Topic setup failed: {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
