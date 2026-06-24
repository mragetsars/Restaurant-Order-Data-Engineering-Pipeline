#!/usr/bin/env python3
"""Dependency-free reference check for the historical dataset.

This is not a replacement for the required PySpark batch job. It exists so the
repository can be smoke-tested even in minimal environments without Spark. It
applies the same validation logic and prints a compact expected-output summary.
"""

from __future__ import annotations

import collections
import datetime as dt
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from order_validation import validate_order  # noqa: E402


def main() -> int:
    path = Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "data" / "historical_data.json"
    total = valid = 0
    error_counts = collections.Counter()
    item_qty = collections.Counter()
    revenue_by_restaurant = collections.Counter()
    hourly = collections.Counter()
    city_revenue = collections.Counter()

    with path.open("r", encoding="utf-8") as f:
        for line in f:
            if not line.strip():
                continue
            order = json.loads(line)
            total += 1
            errors = validate_order(order)
            if errors:
                error_counts.update(errors)
                continue
            valid += 1
            for item in order.get("items", []):
                item_qty[item.get("food_item", "UNKNOWN")] += int(item.get("quantity") or 0)
            revenue_by_restaurant[(str(order.get("restaurant_id")), order.get("restaurant_name"))] += float(order.get("order_price") or 0)
            city_revenue[order.get("restaurant_city", "UNKNOWN")] += float(order.get("order_price") or 0)
            order_time = order.get("order_time", "")
            try:
                hour = dt.datetime.fromisoformat(order_time.replace("Z", "+00:00")).hour
                hourly[hour] += 1
            except ValueError:
                pass

    summary = {
        "total_orders": total,
        "valid_orders": valid,
        "invalid_orders": total - valid,
        "error_counts": dict(error_counts),
        "top_items_by_quantity": item_qty.most_common(10),
        "top_restaurants_by_revenue": [
            {"restaurant_id": rid, "restaurant_name": name, "total_revenue": round(value, 2)}
            for (rid, name), value in revenue_by_restaurant.most_common(5)
        ],
        "peak_hour_utc": max(hourly.items(), key=lambda kv: kv[1]) if hourly else None,
        "off_peak_hour_utc": min(hourly.items(), key=lambda kv: kv[1]) if hourly else None,
        "top_cities_by_revenue": [(city, round(value, 2)) for city, value in city_revenue.most_common(5)],
    }
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
