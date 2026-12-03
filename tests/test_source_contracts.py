import csv
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path


CONTRACTS = {
    "customers": (
        "customer_id customer_name email city state created_at",
        100
    ),
    "products": (
        "product_id product_name category unit_price active_flag",
        30
    ),
    "orders": (
        "order_id customer_id product_id order_date quantity "
        "unit_price order_status source_sequence updated_at",
        500
    ),
    "cdc": (
        "event_id operation event_sequence event_timestamp "
        "order_id customer_id product_id order_date quantity "
        "unit_price order_status updated_at",
        5
    )
}

VALID_STATUSES = {"PLACED", "SHIPPED", "COMPLETED", "CANCELLED"}


def read_source(path, dataset):
    fields, expected_count = CONTRACTS[dataset]
    fields = fields.split()

    with path.open(encoding="utf-8", newline="") as file:
        reader = csv.reader(file, strict=True)

        assert next(reader) == fields, f"{path.name}: invalid header"

        rows = []
        for line, values in enumerate(reader, start=2):
            assert len(values) == len(fields), (
                f"{path.name}: invalid row width at line {line}"
            )
            rows.append(dict(zip(fields, values)))

    assert len(rows) == expected_count, (
        f"{path.name}: unexpected record count"
    )
    return rows


def validate_id(value):
    assert value and not any(c.isspace() for c in value)


def unique_ids(rows, field):
    values = [row[field] for row in rows]

    for value in values:
        validate_id(value)

    assert len(values) == len(set(values)), f"Duplicate {field}"
    return set(values)


def validate_timestamp(value):
    timestamp = datetime.fromisoformat(value)
    assert timestamp.utcoffset() == timedelta(0)
    return timestamp


def validate_price(value):
    price = Decimal(value)

    assert price.is_finite() and price > 0
    assert price < Decimal("10000000000000000")
    assert price.as_tuple().exponent >= -2


def validate_order(row, customer_ids, product_ids):
    validate_id(row["order_id"])

    assert row["customer_id"] in customer_ids
    assert row["product_id"] in product_ids
    assert 0 < int(row["quantity"]) <= 2147483647
    assert row["order_status"] in VALID_STATUSES

    validate_price(row["unit_price"])
    date.fromisoformat(row["order_date"])
    validate_timestamp(row["updated_at"])


def validate_sources(base_path):
    base = Path(base_path)

    customers = read_source(
        base / "initial/customers.csv", "customers"
    )
    products = read_source(
        base / "initial/products.csv", "products"
    )
    orders = read_source(
        base / "initial/orders.csv", "orders"
    )

    customer_ids = unique_ids(customers, "customer_id")
    product_ids = unique_ids(products, "product_id")
    unique_ids(orders, "order_id")

    for row in customers:
        assert row["customer_name"].strip()
        validate_timestamp(row["created_at"])

    for row in products:
        assert row["product_name"].strip()
        assert row["category"].strip()
        assert row["active_flag"] in {"true", "false"}
        validate_price(row["unit_price"])

    state = {}

    for row in orders:
        validate_order(row, customer_ids, product_ids)

        sequence = int(row["source_sequence"])
        assert 0 <= sequence <= 9223372036854775807

        state[row["order_id"]] = (
            sequence,
            validate_timestamp(row["updated_at"]),
            False
        )

    events = []

    for batch in range(1, 4):
        events.extend(read_source(
            base / f"cdc/orders_cdc_{batch:03}.csv", "cdc"
        ))

    unique_ids(events, "event_id")

    for event in events:
        order_id = event["order_id"]
        operation = event["operation"]
        sequence = int(event["event_sequence"])
        timestamp = validate_timestamp(event["event_timestamp"])

        validate_id(order_id)
        assert operation in {"I", "U", "D"}
        assert 0 <= sequence <= 9223372036854775807

        if operation != "D":
            validate_order(event, customer_ids, product_ids)

        if operation == "I":
            assert order_id not in state
        else:
            assert order_id in state

            previous_sequence, previous_timestamp, deleted = state[order_id]

            assert (sequence, timestamp) > (
                previous_sequence, previous_timestamp
            )
            assert not deleted

        state[order_id] = (sequence, timestamp, operation == "D")

    return {
        "customers": len(customers),
        "products": len(products),
        "initial_orders": len(orders),
        "cdc_events": len(events),
        "total_records": (
            len(customers) + len(products) + len(orders) + len(events)
        ),
        "expected_final_orders": len(state),
        "expected_deleted_orders": sum(v[2] for v in state.values())
    }