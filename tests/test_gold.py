from lakehouse import gold


def test_sale_counts_for_the_city_at_the_time_of_the_order(spark):
    spark.sql("""select 1L customer_id, 'Pune' city, 'consumer' segment, 1L _offset,
        timestamp'2026-01-02' valid_from, timestamp'2026-02-01' valid_to
        union all select 1L, 'Delhi', 'consumer', 2L, timestamp'2026-02-01', null
        """).createOrReplaceTempView("customers_history")
    spark.sql("select 1L product_id, 'Pan' name, 'Kitchen' category").createOrReplaceTempView(
        "products"
    )
    order = "{}L order_id, 1L customer_id, 1L product_id, 2 quantity, 10.00BD unit_price"
    rows = [
        ("2026-01-01", "placed", "false"),  # before the first version: falls back to Pune
        ("2026-01-15", "placed", "false"),  # Pune
        ("2026-03-01", "shipped", "false"),  # Delhi
        ("2026-03-01", "cancelled", "false"),  # not a sale
        ("2026-03-01", "placed", "true"),  # deleted in the source
    ]
    spark.sql(
        " union all ".join(
            f"select {order.format(i)}, timestamp'{day}' ordered_at, '{status}' status, "
            f"{deleted} _deleted"
            for i, (day, status, deleted) in enumerate(rows)
        )
    ).createOrReplaceTempView("orders")

    result = gold.build(spark)
    cities = {r.customer_city: float(r.revenue) for r in result["sales_by_city"].collect()}
    assert cities == {"Pune": 40.0, "Delhi": 20.0}
    assert sum(r.orders for r in result["daily_sales"].collect()) == 3
