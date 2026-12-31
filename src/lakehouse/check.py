"""Compare the lakehouse with the source database, row by row.

Stop the simulator and run the pipeline once first, so both sides are at rest.
"""

import os
import sys

import psycopg
from pyspark.sql import functions as F

from lakehouse import gold
from lakehouse.session import get_spark, path
from lakehouse.tables import TABLES

SOURCE_REVENUE = (
    "select coalesce(sum(quantity * unit_price), 0) from orders where status <> 'cancelled'"
)


def main() -> int:
    spark = get_spark("check")
    failed = False

    def report(name: str, ok: bool, detail: str) -> None:
        nonlocal failed
        failed |= not ok
        print(f"{'ok  ' if ok else 'FAIL'} {name}: {detail}")

    with psycopg.connect(os.environ.get("DATABASE_URL", "")) as conn:
        for table in TABLES.values():
            columns = [c for c, dtype in table.columns.items() if dtype != "timestamp"]
            source = set(conn.execute(f"select {', '.join(columns)} from {table.name}"))
            silver = spark.read.format("delta").load(path("silver", table.name))
            target = [tuple(r) for r in silver.where("not _deleted").select(*columns).collect()]
            missing, extra = len(source - set(target)), len(set(target) - source)
            ok = not missing and not extra and len(target) == len(source)
            detail = f"{len(source)} source, {len(target)} silver, {missing} missing, {extra} extra"
            report(f"silver.{table.name}", ok, detail)

        expected = conn.execute(SOURCE_REVENUE).fetchone()[0]
    for name in gold.SUMMARIES:
        summary = spark.read.format("delta").load(path("gold", name))
        actual = summary.agg(F.sum("revenue")).first()[0] or 0
        report(f"gold.{name}", actual == expected, f"revenue {actual}, source {expected}")

    gold.register_silver(spark)
    live = spark.sql("select count(*) from customers where not _deleted").first()[0]
    current = spark.sql("select count(*) from customers_history where is_current").first()[0]
    report("one current version per live customer", live == current, f"{current} for {live}")
    broken = spark.sql(
        "select count(*) from (select valid_to, lead(valid_from) over "
        "(partition by customer_id order by _offset) as next_from from customers_history) "
        "where next_from < valid_to or (valid_to is null and next_from is not null)"
    ).first()[0]
    report("history has no overlaps", broken == 0, f"{broken} overlapping versions")
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
