"""Deterministic multi-day e-commerce dataset generator with SCD2 updates and DQ anomalies."""

from __future__ import annotations

import csv
import io
import random
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any

BASE_PRODUCTS: list[dict[str, Any]] = [
    {"product_id": "PROD-001", "product_name": "Noise-Canceling Headphones", "category": "Electronics", "unit_price_usd": "249.99"},
    {"product_id": "PROD-002", "product_name": "Mechanical Keyboard Pro", "category": "Electronics", "unit_price_usd": "149.50"},
    {"product_id": "PROD-003", "product_name": "4K USB-C Hub", "category": "Electronics", "unit_price_usd": "79.00"},
    {"product_id": "PROD-004", "product_name": "Merino Wool Hoodie", "category": "Apparel", "unit_price_usd": "118.00"},
    {"product_id": "PROD-005", "product_name": "Running Trail Shoes", "category": "Apparel", "unit_price_usd": "135.00"},
    {"product_id": "PROD-006", "product_name": "Espresso Pour-Over Kettle", "category": "Home", "unit_price_usd": "89.95"},
    {"product_id": "PROD-007", "product_name": "Ergonomic Desk Lamp", "category": "Home", "unit_price_usd": "64.50"},
    {"product_id": "PROD-008", "product_name": "Smart Fitness Watch", "category": "Fitness", "unit_price_usd": "199.00"},
    {"product_id": "PROD-009", "product_name": "Adjustable Dumbbell Set", "category": "Fitness", "unit_price_usd": "299.00"},
    {"product_id": "PROD-010", "product_name": "Insulated Water Bottle", "category": "Fitness", "unit_price_usd": "34.00"},
]

BASE_CUSTOMERS: list[dict[str, Any]] = [
    {"customer_id": "CUST-001", "full_name": "Aarav Sharma", "email": "aarav.sharma@example.com", "address": "12 MG Road", "city": "Bengaluru", "country": "IN", "loyalty_tier": "Silver"},
    {"customer_id": "CUST-002", "full_name": "Maya Lin", "email": "maya.lin@example.com", "address": "410 Congress Ave", "city": "Austin", "country": "US", "loyalty_tier": "Gold"},
    {"customer_id": "CUST-003", "full_name": "Liam O'Connor", "email": "liam.oconnor@example.com", "address": "22 Baker St", "city": "London", "country": "UK", "loyalty_tier": "Bronze"},
    {"customer_id": "CUST-004", "full_name": "Elena Rostova", "email": "elena.rostova@example.com", "address": "88 Friedrichstr", "city": "Berlin", "country": "DE", "loyalty_tier": "Gold"},
    {"customer_id": "CUST-005", "full_name": "Noah Patel", "email": "noah.patel@example.com", "address": "700 Market St", "city": "San Francisco", "country": "US", "loyalty_tier": "Platinum"},
    {"customer_id": "CUST-006", "full_name": "Sofia Rossi", "email": "sofia.rossi@example.com", "address": "15 Via Roma", "city": "Milan", "country": "IT", "loyalty_tier": "Silver"},
    {"customer_id": "CUST-007", "full_name": "Ethan Brooks", "email": "ethan.brooks@example.com", "address": "99 King St W", "city": "Toronto", "country": "CA", "loyalty_tier": "Bronze"},
    {"customer_id": "CUST-008", "full_name": "Priya Nair", "email": "priya.nair@example.com", "address": "5 Marine Drive", "city": "Mumbai", "country": "IN", "loyalty_tier": "Gold"},
    {"customer_id": "CUST-009", "full_name": "Lucas Moreau", "email": "lucas.moreau@example.com", "address": "44 Rue de Rivoli", "city": "Paris", "country": "FR", "loyalty_tier": "Silver"},
    {"customer_id": "CUST-010", "full_name": "Hannah Kim", "email": "hannah.kim@example.com", "address": "1200 Pine St", "city": "Seattle", "country": "US", "loyalty_tier": "Bronze"},
    {"customer_id": "CUST-011", "full_name": "Mateo Silva", "email": "mateo.silva@example.com", "address": "301 Gran Via", "city": "Madrid", "country": "ES", "loyalty_tier": "Silver"},
    {"customer_id": "CUST-012", "full_name": "Chloe Dubois", "email": "chloe.dubois@example.com", "address": "18 Rue Sainte", "city": "Lyon", "country": "FR", "loyalty_tier": "Gold"},
]

CURRENCIES = ["USD", "EUR", "GBP", "INR", "CAD"]
ORDER_STATUSES = ["COMPLETED", "COMPLETED", "COMPLETED", "SHIPPED", "PROCESSING"]


@dataclass
class GeneratedBatch:
    """Container for one day's raw e-commerce CSV payloads and summary stats."""

    batch_date: str
    customers_csv: str
    products_csv: str
    orders_csv: str
    customers_count: int
    products_count: int
    orders_count: int


def _to_csv(rows: list[dict[str, Any]], fieldnames: list[str]) -> str:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue()


def _customers_for_date(batch_date: str, base_start: str = "2026-01-01") -> list[dict[str, Any]]:
    """Build deterministic customer snapshot for batch_date including SCD Type 2 changes."""
    d_target = date.fromisoformat(batch_date)
    d_base = date.fromisoformat(base_start)
    day_idx = (d_target - d_base).days
    ts = f"{batch_date}T08:00:00Z"

    customers = [dict(c, updated_at=ts) for c in BASE_CUSTOMERS]

    if day_idx >= 1:
        # SCD Type 2 attribute updates on Day 2+
        for c in customers:
            if c["customer_id"] == "CUST-001":
                c["loyalty_tier"] = "Gold"
            elif c["customer_id"] == "CUST-002":
                c["address"] = "500 Terry Ave N"
                c["city"] = "Seattle"
            elif c["customer_id"] == "CUST-003":
                c["loyalty_tier"] = "Silver"

        customers.extend([
            {"customer_id": "CUST-013", "full_name": "Zoe Chen", "email": "zoe.chen@example.com", "address": "88 Orchard Rd", "city": "Singapore", "country": "SG", "loyalty_tier": "Silver", "updated_at": ts},
            {"customer_id": "CUST-014", "full_name": "Omar Hassan", "email": "omar.hassan@example.com", "address": "14 Nile Corniche", "city": "Cairo", "country": "EG", "loyalty_tier": "Bronze", "updated_at": ts},
        ])

    if day_idx >= 2:
        for c in customers:
            if c["customer_id"] == "CUST-004":
                c["loyalty_tier"] = "Platinum"
            elif c["customer_id"] == "CUST-007":
                c["loyalty_tier"] = "Silver"
                c["city"] = "Vancouver"
                c["address"] = "210 Robson St"

        customers.append(
            {"customer_id": "CUST-015", "full_name": "Isla MacLeod", "email": "isla.macleod@example.com", "address": "7 Royal Mile", "city": "Edinburgh", "country": "UK", "loyalty_tier": "Gold", "updated_at": ts}
        )

    return customers


def generate_batch(batch_date: str, base_start: str = "2026-01-01") -> GeneratedBatch:
    """Generate deterministic raw CSV payloads (customers, products, orders) for batch_date."""
    d_target = date.fromisoformat(batch_date)
    d_base = date.fromisoformat(base_start)
    day_idx = (d_target - d_base).days
    rng = random.Random(f"lakehouse-{batch_date}")

    customers = _customers_for_date(batch_date, base_start=base_start)
    valid_customer_ids = [c["customer_id"] for c in customers]
    products = [dict(p, updated_at=f"{batch_date}T08:00:00Z") for p in BASE_PRODUCTS]

    # Generate baseline valid orders
    num_valid_orders = 30 if day_idx == 0 else 24
    orders: list[dict[str, Any]] = []
    compact_date = batch_date.replace("-", "")

    for i in range(1, num_valid_orders + 1):
        cust_id = rng.choice(valid_customer_ids)
        prod = rng.choice(products)
        qty = rng.randint(1, 4)
        currency = rng.choice(CURRENCIES)
        base_usd = float(prod["unit_price_usd"]) * qty
        # Apply approximate currency multiplier so raw amounts look realistic
        fx_approx = {"USD": 1.0, "EUR": 0.92, "GBP": 0.79, "INR": 83.5, "CAD": 1.36}[currency]
        raw_amount = round(base_usd * fx_approx, 2)
        hour = rng.randint(0, 22)
        minute = rng.randint(0, 59)
        order_ts = f"{batch_date}T{hour:02d}:{minute:02d}:00Z"

        orders.append({
            "order_id": f"ORD-{compact_date}-{i:03d}",
            "customer_id": cust_id,
            "product_id": prod["product_id"],
            "quantity": str(qty),
            "order_amount": f"{raw_amount:.2f}",
            "currency": currency,
            "order_status": rng.choice(ORDER_STATUSES),
            "order_date": order_ts,
            "updated_at": order_ts,
        })

    # Inject realistic DQ failures and duplicate records on Day 2+ (and Day 1 keeps 100% clean baseline or light test)
    if day_idx >= 1:
        bad_ts = f"{batch_date}T23:05:00Z"
        orders.extend([
            # Negative amount -> Quarantine
            {
                "order_id": f"ORD-{compact_date}-901",
                "customer_id": "CUST-001",
                "product_id": "PROD-001",
                "quantity": "1",
                "order_amount": "-45.00",
                "currency": "USD",
                "order_status": "COMPLETED",
                "order_date": bad_ts,
                "updated_at": bad_ts,
            },
            # Missing order_date -> Quarantine
            {
                "order_id": f"ORD-{compact_date}-902",
                "customer_id": "CUST-002",
                "product_id": "PROD-002",
                "quantity": "2",
                "order_amount": "299.00",
                "currency": "USD",
                "order_status": "COMPLETED",
                "order_date": "",
                "updated_at": bad_ts,
            },
            # Unknown / orphan customer_id -> Quarantine
            {
                "order_id": f"ORD-{compact_date}-903",
                "customer_id": "CUST-999",
                "product_id": "PROD-003",
                "quantity": "1",
                "order_amount": "79.00",
                "currency": "USD",
                "order_status": "COMPLETED",
                "order_date": bad_ts,
                "updated_at": bad_ts,
            },
            # Zero quantity -> Quarantine
            {
                "order_id": f"ORD-{compact_date}-904",
                "customer_id": "CUST-004",
                "product_id": "PROD-004",
                "quantity": "0",
                "order_amount": "118.00",
                "currency": "EUR",
                "order_status": "COMPLETED",
                "order_date": bad_ts,
                "updated_at": bad_ts,
            },
            # Invalid currency -> Quarantine
            {
                "order_id": f"ORD-{compact_date}-905",
                "customer_id": "CUST-005",
                "product_id": "PROD-005",
                "quantity": "1",
                "order_amount": "135.00",
                "currency": "XYZ",
                "order_status": "SHIPPED",
                "order_date": bad_ts,
                "updated_at": bad_ts,
            },
        ])

        # Duplicate order_id with newer updated_at -> Silver deduplication test
        dup = dict(orders[0])
        dup_dt = datetime.fromisoformat(dup["updated_at"].replace("Z", "+00:00")) + timedelta(minutes=15)
        dup["updated_at"] = dup_dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        dup["order_status"] = "SHIPPED"
        orders.append(dup)

    customers_csv = _to_csv(
        customers,
        ["customer_id", "full_name", "email", "address", "city", "country", "loyalty_tier", "updated_at"],
    )
    products_csv = _to_csv(
        products,
        ["product_id", "product_name", "category", "unit_price_usd", "updated_at"],
    )
    orders_csv = _to_csv(
        orders,
        ["order_id", "customer_id", "product_id", "quantity", "order_amount", "currency", "order_status", "order_date", "updated_at"],
    )

    return GeneratedBatch(
        batch_date=batch_date,
        customers_csv=customers_csv,
        products_csv=products_csv,
        orders_csv=orders_csv,
        customers_count=len(customers),
        products_count=len(products),
        orders_count=len(orders),
    )
