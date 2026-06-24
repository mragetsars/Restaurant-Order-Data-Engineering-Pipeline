"""Pure-Python stateless validation utilities for the restaurant-ordering platform order events.

These functions are intentionally free of Kafka/Spark dependencies so they can be
unit-tested quickly and reused by the Q2 Kafka consumer.
"""

from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Any, Dict, Iterable, List

INVALID_PHONE = "INVALID_PHONE"
ORDER_MODE_CONFLICT = "ORDER_MODE_CONFLICT"
PRICE_MISMATCH = "PRICE_MISMATCH"

PRICE_TOLERANCE = Decimal("0.01")


def _to_decimal(value: Any, default: Decimal = Decimal("0")) -> Decimal:
    """Convert JSON numeric values to Decimal without inheriting float noise."""
    try:
        if value is None:
            return default
        return Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        return default


def calculate_items_total(items: Iterable[Dict[str, Any]] | None) -> Decimal:
    """Return sum(unit_price * quantity) for the order items."""
    if not isinstance(items, list):
        return Decimal("0")

    total = Decimal("0")
    for item in items:
        if not isinstance(item, dict):
            continue
        unit_price = _to_decimal(item.get("unit_price"))
        quantity = _to_decimal(item.get("quantity"))
        total += unit_price * quantity
    return total.quantize(Decimal("0.01"))


def validate_order(order: Dict[str, Any]) -> List[str]:
    """Apply the three required Q2 stateless validation rules.

    Returns a deterministic list of error types. The rules match the assignment:
    1) phone_number must start with +91 or 080
    2) request_online and request_table cannot both be true
    3) order_price must equal sum(unit_price * quantity) up to one cent
    """
    errors: List[str] = []

    phone = str(order.get("phone_number", ""))
    if not (phone.startswith("+91") or phone.startswith("080")):
        errors.append(INVALID_PHONE)

    if order.get("request_online") is True and order.get("request_table") is True:
        errors.append(ORDER_MODE_CONFLICT)

    calculated_price = calculate_items_total(order.get("items"))
    order_price = _to_decimal(order.get("order_price")).quantize(Decimal("0.01"))
    if abs(order_price - calculated_price) > PRICE_TOLERANCE:
        errors.append(PRICE_MISMATCH)

    return errors


def build_error_event(order: Dict[str, Any], errors: List[str]) -> Dict[str, Any]:
    """Build the required restaurant.error_log payload."""
    return {
        "order_id": order.get("order_id", "UNKNOWN"),
        "error_type": "MULTI" if len(errors) > 1 else errors[0],
        "error_reason": errors,
        "original_order": order,
    }
