#!/usr/bin/env python3
"""Q2 Kafka validator/gatekeeper consumer for the restaurant-ordering platform.

Consumes raw orders from restaurant.order, applies the required fast stateless
validation rules, and routes each message to either restaurant.valid or
restaurant.error_log.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
from typing import Any, Dict

from confluent_kafka import Consumer, KafkaException, Producer

from order_validation import build_error_event, validate_order

LOG_FORMAT = "%(asctime)s - %(levelname)s - %(message)s"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Restaurant-order stateless order validator")
    parser.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BROKER", "localhost:9092"))
    parser.add_argument("--input-topic", default=os.getenv("ORDER_TOPIC", "restaurant.order"))
    parser.add_argument("--valid-topic", default=os.getenv("VALID_TOPIC", "restaurant.valid"))
    parser.add_argument("--error-topic", default=os.getenv("ERROR_TOPIC", "restaurant.error_log"))
    parser.add_argument("--group-id", default=os.getenv("VALIDATOR_GROUP_ID", "restaurant_gatekeeper_group"))
    parser.add_argument("--offset-reset", default=os.getenv("OFFSET_RESET", "earliest"), choices=["earliest", "latest"])
    parser.add_argument("--flush-every", type=int, default=int(os.getenv("FLUSH_EVERY", "100")))
    parser.add_argument("--log-level", default=os.getenv("LOG_LEVEL", "INFO"))
    return parser.parse_args()


def json_dumps(payload: Dict[str, Any]) -> bytes:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def delivery_report(err, msg) -> None:
    if err is not None:
        logging.error("Kafka delivery failed for topic=%s: %s", getattr(msg, "topic", lambda: "?")(), err)


def process_message(msg, producer: Producer, valid_topic: str, error_topic: str) -> str:
    """Route one consumed Kafka message and return 'valid', 'invalid', or 'malformed'."""
    raw_value = msg.value()
    key = msg.key()
    key_text = key.decode("utf-8", errors="replace") if isinstance(key, bytes) else key

    try:
        order = json.loads(raw_value.decode("utf-8"))
        if not isinstance(order, dict):
            raise ValueError("Top-level JSON is not an object")
    except Exception as exc:  # producer should not do this, but keep the pipeline resilient
        malformed_event = {
            "order_id": "UNKNOWN",
            "error_type": "MALFORMED_JSON",
            "error_reason": ["MALFORMED_JSON", str(exc)],
            "original_order": {"raw_message": raw_value.decode("utf-8", errors="replace")},
        }
        producer.produce(error_topic, key=key_text, value=json_dumps(malformed_event), callback=delivery_report)
        logging.warning("[REJECTED] malformed JSON routed to %s | reason=%s", error_topic, exc)
        return "malformed"

    errors = validate_order(order)
    order_id = str(order.get("order_id", "UNKNOWN"))

    if errors:
        error_event = build_error_event(order, errors)
        producer.produce(error_topic, key=order_id, value=json_dumps(error_event), callback=delivery_report)
        logging.info("[REJECTED] order_id=%s | errors=%s", order_id, errors)
        return "invalid"

    producer.produce(valid_topic, key=order_id, value=json_dumps(order), callback=delivery_report)
    logging.info("[ACCEPTED] order_id=%s routed to %s", order_id, valid_topic)
    return "valid"


def main() -> int:
    args = parse_args()
    logging.basicConfig(level=args.log_level.upper(), format=LOG_FORMAT)

    consumer_config = {
        "bootstrap.servers": args.bootstrap_servers,
        "group.id": args.group_id,
        "auto.offset.reset": args.offset_reset,
        "enable.auto.commit": False,
    }
    producer_config = {
        "bootstrap.servers": args.bootstrap_servers,
        "enable.idempotence": True,
        "acks": "all",
    }

    consumer = Consumer(consumer_config)
    producer = Producer(producer_config)
    stop = False

    def request_shutdown(signum, _frame):
        nonlocal stop
        logging.info("Received signal %s; shutting down after current poll.", signum)
        stop = True

    signal.signal(signal.SIGINT, request_shutdown)
    signal.signal(signal.SIGTERM, request_shutdown)

    processed = {"valid": 0, "invalid": 0, "malformed": 0}
    logging.info("Validator starting: %s -> {%s,%s}", args.input_topic, args.valid_topic, args.error_topic)

    try:
        consumer.subscribe([args.input_topic])
        while not stop:
            msg = consumer.poll(1.0)
            if msg is None:
                producer.poll(0)
                continue
            if msg.error():
                logging.error("Consumer error: %s", msg.error())
                continue

            status = process_message(msg, producer, args.valid_topic, args.error_topic)
            processed[status] += 1
            producer.poll(0)
            consumer.commit(message=msg, asynchronous=True)

            total = sum(processed.values())
            if total % max(args.flush_every, 1) == 0:
                producer.flush(10)
                logging.info("Progress: %s", processed)

    except KafkaException:
        logging.exception("Kafka error in validator")
        return 2
    finally:
        logging.info("Final validator counts: %s", processed)
        consumer.close()
        producer.flush(10)

    return 0


if __name__ == "__main__":
    sys.exit(main())
