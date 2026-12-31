"""Gold: sales summaries, rebuilt from silver on every run.

A cancelled order or a corrected price can change any past day, and a rebuild is always right.
"""

from pyspark.sql import DataFrame, SparkSession

from lakehouse.session import path

SALES = """
select
    o.order_id,
    o.customer_id,
    o.product_id,
    cast(o.ordered_at as date) as order_date,
    o.quantity,
    o.quantity * o.unit_price as revenue,
    p.category,
    p.name as product_name,
    -- Where the customer lived when they ordered, not where they live now. Orders older than
    -- the first captured version use that first version.
    coalesce(h.city, f.city, 'unknown') as customer_city,
    coalesce(h.segment, f.segment, 'unknown') as customer_segment
from orders o
left join products p on p.product_id = o.product_id
left join customers_history h
    on h.customer_id = o.customer_id
    and o.ordered_at >= h.valid_from
    and (h.valid_to is null or o.ordered_at < h.valid_to)
left join (
    select customer_id, min_by(city, _offset) as city, min_by(segment, _offset) as segment
    from customers_history
    group by customer_id
) f on f.customer_id = o.customer_id
where o.status <> 'cancelled' and not o._deleted
"""

SUMMARIES = {
    "daily_sales": """
        select order_date, count(*) as orders, sum(quantity) as units, sum(revenue) as revenue
        from sales group by order_date
    """,
    "sales_by_city": """
        select customer_city, customer_segment, count(*) as orders, sum(revenue) as revenue
        from sales group by customer_city, customer_segment
    """,
    "sales_by_product": """
        select product_id, product_name, category, sum(quantity) as units, sum(revenue) as revenue
        from sales group by product_id, product_name, category
    """,
}


def register_silver(spark: SparkSession) -> None:
    for name in ("customers", "products", "orders", "customers_history"):
        spark.read.format("delta").load(path("silver", name)).createOrReplaceTempView(name)


def build(spark: SparkSession) -> dict[str, DataFrame]:
    spark.sql(SALES).createOrReplaceTempView("sales")
    return {name: spark.sql(sql) for name, sql in SUMMARIES.items()}


def run(spark: SparkSession) -> None:
    register_silver(spark)
    for name, summary in build(spark).items():
        (
            summary.coalesce(1)
            .write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(path("gold", name))
        )
