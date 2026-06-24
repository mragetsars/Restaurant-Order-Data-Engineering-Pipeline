#!/usr/bin/env python3
"""Small dependency-free unit tests for Q2 stateless validation."""

from __future__ import annotations

import copy
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from order_validation import (  # noqa: E402
    INVALID_PHONE,
    ORDER_MODE_CONFLICT,
    PRICE_MISMATCH,
    build_error_event,
    validate_order,
)

BASE_ORDER = {
    "order_id": "order_test_1",
    "user_id": "user_1",
    "restaurant_id": 1,
    "restaurant_name": "Testaurant",
    "restaurant_city": "Tehran",
    "cuisines": ["Persian"],
    "phone_number": "+919999999999",
    "request_online": True,
    "request_table": False,
    "order_time": "2026-05-08T12:00:00Z",
    "items": [
        {"food_item": "Kebab", "category": "Persian", "unit_price": 100.0, "quantity": 2},
        {"food_item": "Doogh", "category": "Drink", "unit_price": 25.5, "quantity": 1},
    ],
    "order_price": 225.5,
}


def test_valid_order():
    assert validate_order(BASE_ORDER) == []


def test_invalid_phone():
    order = copy.deepcopy(BASE_ORDER)
    order["phone_number"] = "12345"
    assert validate_order(order) == [INVALID_PHONE]


def test_mode_conflict():
    order = copy.deepcopy(BASE_ORDER)
    order["request_table"] = True
    assert validate_order(order) == [ORDER_MODE_CONFLICT]


def test_price_mismatch():
    order = copy.deepcopy(BASE_ORDER)
    order["order_price"] = 100.0
    assert validate_order(order) == [PRICE_MISMATCH]


def test_multi_error_payload_preserves_original_order():
    order = copy.deepcopy(BASE_ORDER)
    order["phone_number"] = "bad"
    order["request_table"] = True
    order["order_price"] = 1.0
    errors = validate_order(order)
    event = build_error_event(order, errors)
    assert event["error_type"] == "MULTI"
    assert event["error_reason"] == [INVALID_PHONE, ORDER_MODE_CONFLICT, PRICE_MISMATCH]
    assert event["original_order"] == order


def main():
    for name, fn in sorted(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
            print(f"PASS {name}")


if __name__ == "__main__":
    main()
