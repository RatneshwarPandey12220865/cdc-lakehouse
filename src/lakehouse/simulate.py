"""Act as the online store: keep inserting, updating and deleting rows."""

import argparse
import os
import random
import time
from collections import Counter

import psycopg

CITIES = ["Delhi", "Mumbai", "Bengaluru", "Pune", "Chennai", "Kolkata", "Jaipur"]
FIRST = ["Asha", "Ravi", "Meera", "Karan", "Divya", "Arjun", "Nisha", "Vikram"]
LAST = ["Shah", "Iyer", "Khan", "Das", "Reddy", "Bose", "Nair", "Gill"]
PRODUCTS = {
    "Kitchen": [("Kettle", 1499), ("Pan", 899), ("Knife set", 1299)],
    "Office": [("Desk lamp", 1199), ("Notebook", 149), ("Chair", 6999)],
    "Travel": [("Backpack", 2499), ("Bottle", 599), ("Neck pillow", 499)],
}
# Action and relative frequency.
ACTIONS = {
    "place_order": 55,
    "ship_order": 20,
    "new_customer": 8,
    "move_customer": 6,
    "cancel_order": 5,
    "change_price": 3,
    "delete_customer": 2,
    "delete_order": 1,
}


def new_customer(conn, rng) -> None:
    name = f"{rng.choice(FIRST)} {rng.choice(LAST)}"
    email = f"{name.replace(' ', '.').lower()}{rng.randrange(10_000)}@example.com"
    segment = rng.choices(["consumer", "business"], [4, 1])[0]
    conn.execute(
        "insert into customers (name, email, city, segment) values (%s, %s, %s, %s)",
        (name, email, rng.choice(CITIES), segment),
    )


def seed(conn, rng) -> None:
    if conn.execute("select exists (select from products)").fetchone()[0]:
        return
    for category, items in PRODUCTS.items():
        for name, price in items:
            conn.execute(
                "insert into products (name, category, price) values (%s, %s, %s)",
                (name, category, price),
            )
    for _ in range(50):
        new_customer(conn, rng)


def act(conn, rng, action: str) -> None:
    def pick(table: str, condition: str = "true"):
        key = f"{table.removesuffix('s')}_id"
        row = conn.execute(
            f"select {key} from {table} where {condition} order by random() limit 1"
        ).fetchone()
        return row[0] if row else None

    if action == "new_customer":
        new_customer(conn, rng)
    elif action == "place_order":
        conn.execute(
            "insert into orders (customer_id, product_id, quantity, unit_price, status) "
            "select %s, product_id, %s, price, 'placed' from products where product_id = %s",
            (pick("customers"), rng.randint(1, 4), pick("products")),
        )
    elif action in ("ship_order", "cancel_order"):
        conn.execute(
            "update orders set status = %s, updated_at = now() where order_id = %s",
            (
                "shipped" if action == "ship_order" else "cancelled",
                pick("orders", "status = 'placed'"),
            ),
        )
    elif action == "move_customer":
        conn.execute(
            "update customers set city = %s, updated_at = now() where customer_id = %s",
            (rng.choice(CITIES), pick("customers")),
        )
    elif action == "change_price":
        conn.execute(
            "update products set price = round(price * %s, 2), updated_at = now() "
            "where product_id = %s",
            (rng.choice(["0.9", "0.95", "1.05", "1.1"]), pick("products")),
        )
    elif action == "delete_customer":
        conn.execute("delete from customers where customer_id = %s", (pick("customers"),))
    elif action == "delete_order":
        conn.execute("delete from orders where order_id = %s", (pick("orders"),))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--actions", type=int, help="stop after this many; default is never")
    parser.add_argument("--per-second", type=float, default=5, help="0 = as fast as possible")
    args = parser.parse_args()

    rng, done = random.Random(), Counter()
    with psycopg.connect(os.environ.get("DATABASE_URL", ""), autocommit=True) as conn:
        seed(conn, rng)
        try:
            while args.actions is None or done.total() < args.actions:
                action = rng.choices(list(ACTIONS), list(ACTIONS.values()))[0]
                act(conn, rng, action)
                done[action] += 1
                if args.per_second:
                    time.sleep(1 / args.per_second)
        except KeyboardInterrupt:
            pass
    print(dict(done))


if __name__ == "__main__":
    main()
