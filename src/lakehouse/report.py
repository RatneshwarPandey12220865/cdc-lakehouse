"""Print the reporting queries."""

from lakehouse import gold
from lakehouse.session import get_spark, path

QUERIES = {
    "Sales by day": "select * from daily_sales order by order_date desc limit 7",
    "Best cities, by where customers lived when they ordered": (
        "select customer_city, sum(orders) as orders, sum(revenue) as revenue "
        "from sales_by_city group by customer_city order by revenue desc limit 7"
    ),
    "Best products": (
        "select product_name, category, units, revenue "
        "from sales_by_product order by revenue desc limit 5"
    ),
    "A customer who moved": (
        "select customer_id, city, valid_from, valid_to, is_current from customers_history "
        "where customer_id = (select max_by(customer_id, n) from "
        "(select customer_id, count(*) as n from customers_history group by customer_id)) "
        "order by valid_from"
    ),
}


def main() -> None:
    spark = get_spark("report")
    gold.register_silver(spark)
    for name in gold.SUMMARIES:
        spark.read.format("delta").load(path("gold", name)).createOrReplaceTempView(name)
    for title, sql in QUERIES.items():
        print(f"\n{title}")
        spark.sql(sql).show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
