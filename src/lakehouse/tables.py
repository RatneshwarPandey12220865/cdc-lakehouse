"""The contract for each source table: its key, its columns and their types.

Columns that are not listed here still arrive. Silver adds them as text (see silver.py),
and listing them here later gives them a proper type.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class Table:
    name: str
    key: str
    columns: dict[str, str]


TABLES = {
    t.name: t
    for t in (
        Table(
            "customers",
            "customer_id",
            {
                "customer_id": "bigint",
                "name": "string",
                "email": "string",
                "city": "string",
                "segment": "string",
                "updated_at": "timestamp",
            },
        ),
        Table(
            "products",
            "product_id",
            {
                "product_id": "bigint",
                "name": "string",
                "category": "string",
                "price": "decimal(10,2)",
                "updated_at": "timestamp",
            },
        ),
        Table(
            "orders",
            "order_id",
            {
                "order_id": "bigint",
                "customer_id": "bigint",
                "product_id": "bigint",
                "quantity": "int",
                "unit_price": "decimal(10,2)",
                "status": "string",
                "ordered_at": "timestamp",
                "updated_at": "timestamp",
            },
        ),
    )
}

# A new version is stored in customers_history only when one of these changes.
TRACKED_CUSTOMER_COLUMNS = ("name", "email", "city", "segment")
