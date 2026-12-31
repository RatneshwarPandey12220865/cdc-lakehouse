# Online store lakehouse, fed by change data capture

**Keep analytics tables in step with a changing application database, without querying it for reports.**

A small online store keeps inserting, updating and deleting rows in Postgres. Debezium reads each change from the database log. Spark stores every change, keeps the current state and the customer history, and builds sales summaries.

## How it works

```mermaid
flowchart LR
    store[(Store database<br/>Postgres)] -->|write-ahead log| dbz[Debezium] --> kafka[[Kafka<br/>one topic per table]]
    kafka --> bronze[(Bronze<br/>every change, as sent)]
    bronze --> silver[(Silver<br/>current state)]
    bronze --> history[(Silver<br/>customer history)]
    silver --> gold[(Gold<br/>sales summaries)]
    history --> gold
    gold --> report[Reporting queries]
```

| Layer | Contents | Code |
| --- | --- | --- |
| Bronze | Every change event as text, append only | [bronze.py](src/lakehouse/bronze.py) |
| Silver | `customers`, `products`, `orders`: the latest state of each row. `customers_history`: every version of each customer | [silver.py](src/lakehouse/silver.py) |
| Gold | `daily_sales`, `sales_by_city`, `sales_by_product` | [gold.py](src/lakehouse/gold.py) |

## Run it

You need Docker with about 5 GB of memory.

```sh
docker compose up -d --build
docker compose logs -f pipeline     # one line per layer, every minute
```

The simulator makes about five changes per second, and the pipeline runs once a minute, or as often as your machine can manage.

```sh
docker compose run --rm pipeline python -m lakehouse.report
```

To compare the lakehouse with the store, stop the changes first so both sides are at rest:

```sh
docker compose stop simulator pipeline
docker compose run --rm pipeline python -m lakehouse.pipeline   # one last run
docker compose run --rm pipeline python -m lakehouse.check
```

## Add a column to the source

```sh
docker compose exec -T postgres psql -U shop -d shop < sql/add_column.sql
```

In PowerShell: `Get-Content sql/add_column.sql | docker compose exec -T postgres psql -U shop -d shop`

This adds `loyalty_tier` to `customers` while everything is running. What happens:

1. Debezium includes the new field from the next change onwards.
2. Bronze is unaffected, because it stores the event as text.
3. Silver finds a field it does not know, and adds it as a text column. Older rows have null until they change.
4. To give the column a proper type, or to track it in the history, add it to [tables.py](src/lakehouse/tables.py).

Not every change is this easy. If a column's **type** changes to something that cannot be converted, silver stops with an error instead of storing wrong values. Bronze keeps collecting, so nothing is lost while you fix it.

## How it stays correct

- **Order:** all changes to one row go to one Kafka partition, so a higher offset always means a later change. Every silver row stores the offset that produced it.
- **Repeats:** a merge applies a change only if its offset is higher than the stored one. Running a batch twice changes nothing.
- **Deletes:** silver flags a deleted row and does not remove it. If it were removed, a repeated old insert would bring it back.
- **History:** a sale counts for the city where the customer lived when they ordered, even if they have moved since.

## Results

From a run with 1,600 changes to the store, with the new column added partway through. `lakehouse.check` compares every row with the source:

```text
ok   silver.customers: 144 source, 144 silver, 0 missing, 0 extra
ok   silver.products: 9 source, 9 silver, 0 missing, 0 extra
ok   silver.orders: 902 source, 902 silver, 0 missing, 0 extra
ok   gold.daily_sales: revenue 3573799.41, source 3573799.41
ok   gold.sales_by_city: revenue 3573799.41, source 3573799.41
ok   gold.sales_by_product: revenue 3573799.41, source 3573799.41
ok   one current version per live customer: 144 for 144
ok   history has no overlaps: 0 overlapping versions
```

One customer who moved three times, from `lakehouse.report`:

```text
+-----------+-------+-----------------------+-----------------------+----------+
|customer_id|city   |valid_from             |valid_to               |is_current|
+-----------+-------+-----------------------+-----------------------+----------+
|13         |Mumbai |2026-12-30 21:31:57.059|2026-12-30 21:45:01.434|false     |
|13         |Jaipur |2026-12-30 21:45:01.434|2026-12-30 21:45:01.546|false     |
|13         |Kolkata|2026-12-30 21:45:01.546|2026-12-30 21:45:01.677|false     |
|13         |Pune   |2026-12-30 21:45:01.677|NULL                   |true      |
+-----------+-------+-----------------------+-----------------------+----------+
```

**Replay test.** I deleted silver's checkpoints and processed all 1,532 change events again on top of the finished tables. Every table came out identical, by row count and by hash.

**New column.** `loyalty_tier` reached silver without a code change: 21 live customers have `gold`, and the other 123 have null.

## Decisions

| Choice | Why | Instead of |
| --- | --- | --- |
| Debezium reading the database log | Sees deletes and every change in between, with little load on the store | Polling an `updated_at` column, which misses deletes |
| Payload as text in bronze | A schema change cannot break it, and silver can be rebuilt from it | Typed columns in bronze |
| Offsets for ordering | One rule covers repeats and late arrivals | Timestamps, which can be equal |
| Flagged deletes | Safe to repeat | Removing the rows |
| Rebuild gold on every run | A cancelled order can change any past day, and the data is small | Incremental updates, worth it once a rebuild gets slow |
| Short runs every minute (`availableNow`) | One small Spark process covers all layers in order | A streaming query for each table, all running at once |

## What broke, and the fix

- **Small tables were slow.** A run over a few hundred rows took nearly three minutes. The Spark log showed 50 tasks for each read of a table: Delta splits its own table log into 50 parts by default. Setting `spark.databricks.delta.snapshotPartitions` to 2 cut silver from 94 to 59 seconds and gold from 42 to 16.
- **Tests hung on Windows.** The test helper built its data with `createDataFrame`, which starts a separate Python worker, and that worker stalled. The helper now writes a JSON file that Spark reads directly. The pipeline itself never starts Python workers.

## Numbers

Measured on a Windows laptop (8 threads, 14 GB RAM, under 1 GB free), running every service directly, without Docker.

| Measure | Result |
| --- | --- |
| Change events captured | 1,532, of which 311 came from the first snapshot |
| Rows in silver | 1,098 across three tables, including rows flagged as deleted |
| Customer versions | 225 for 169 customers |
| One pipeline run after Spark has started | Bronze 34 s, silver 59 s, gold 16 s |
| Cost | Nothing. Everything runs locally |

Most of that time is fixed overhead, not data volume.

## Limits

- The Docker Compose stack has only run in CI, which starts each pipeline run by hand. The `pipeline` service that repeats every minute has not been run in Docker.
- History starts when capture starts. Orders placed before that use the customer's first known version.
- Offsets are comparable only within one topic. If you recreate the Kafka topics, delete the lake as well.
- Do not add partitions to a topic that is in use. Changes to one row could then be in two partitions.
- If the connector is off for long, Postgres keeps its log for it. `max_slot_wal_keep_size` limits that to 2 GB, after which the connector needs a new snapshot.
