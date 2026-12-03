import csv
import random
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

CUSTOMER_FIELDS = (
    "customer_id customer_name email city state created_at"
).split()

PRODUCT_FIELDS = (
    "product_id product_name category unit_price active_flag"
).split()

ORDER_FIELDS = (
    "order_id customer_id product_id order_date quantity "
    "unit_price order_status source_sequence updated_at"
).split()

CDC_FIELDS = [
    "event_id", "operation", "event_sequence", "event_timestamp"
] + [f for f in ORDER_FIELDS if f != "source_sequence"]


def generate_source_data(base_path):
    rng = random.Random(42)
    base = Path(base_path)
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)

    # Generate customers
    customers = [
        (
            f"C{i:05}", f"Customer {i}",
            f"customer{i}@example.com",
            "Dallas", "TX", start.isoformat()
        )
        for i in range(1, 101)
    ]

    # Generate products
    products = [
        (
            f"P{i:05}", f"Product {i}",
            ["Home", "Electronics", "Clothing"][i % 3],
            Decimal(rng.randint(500, 20000)) / 100,
            "true"
        )
        for i in range(1, 31)
    ]

    # Generate initial orders
    orders = []

    for i in range(1, 501):
        product = rng.choice(products)
        ts = start + timedelta(days=rng.randrange(60))

        orders.append(dict(zip(ORDER_FIELDS, (
            f"O{i:05}",
            rng.choice(customers)[0],
            product[0],
            ts.date().isoformat(),
            rng.randint(1, 5),
            product[3],
            rng.choice([
                "PLACED", "SHIPPED",
                "COMPLETED", "CANCELLED"
            ]),
            1000 + i,
            ts.isoformat()
        ))))

    files = {
        "initial/customers.csv": (
            CUSTOMER_FIELDS, customers
        ),
        "initial/products.csv": (
            PRODUCT_FIELDS, products
        ),
        "initial/orders.csv": (
            ORDER_FIELDS,
            [tuple(o[f] for f in ORDER_FIELDS) for o in orders]
        )
    }

    # Generate three CDC batches
    for batch in range(3):
        events = []

        for offset, operation in enumerate(("I", "U", "U", "D", "U")):
            n = batch * 5 + offset + 1
            ts = start + timedelta(days=60, minutes=n)

            order = orders[batch * 4 + max(0, offset - 1)].copy()

            if operation == "I":
                order.update(
                    order_id=f"O{501 + batch:05}",
                    order_date=ts.date().isoformat()
                )

            if operation == "U":
                order.update(
                    quantity=order["quantity"] + 1,
                    order_status="COMPLETED"
                )

            order["updated_at"] = ts.isoformat()

            payload = [
                order[f] if operation != "D" or f == "order_id" else ""
                for f in ORDER_FIELDS
                if f != "source_sequence"
            ]

            events.append((
                f"E{n:05}",
                operation,
                2000 + n,
                ts.isoformat(),
                *payload
            ))

        files[f"cdc/orders_cdc_{batch + 1:03}.csv"] = (
            CDC_FIELDS, events
        )

    # Protect existing source files
    if any((base / name).exists() for name in files):
        raise FileExistsError(
            "Source files already exist; refusing to overwrite."
        )

    # Write source files
    for name, (fields, rows) in files.items():
        with (base / name).open(
            "x", encoding="utf-8", newline=""
        ) as file:
            writer = csv.writer(file)
            writer.writerow(fields)
            writer.writerows(rows)

    return {
        name: len(rows)
        for name, (_, rows) in files.items()
    }