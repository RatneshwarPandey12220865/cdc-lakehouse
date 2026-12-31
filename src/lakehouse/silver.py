"""Silver: the current state of each table, and the full history of customers.

Every row carries _offset, the Kafka offset of the change that produced it. All changes to
one key are in one partition, so a higher offset always means a later change. Comparing
offsets makes the merges safe to repeat and safe against changes arriving out of order.
"""

from collections.abc import Callable
from functools import partial

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from lakehouse.session import checkpoint, path
from lakehouse.tables import TABLES, TRACKED_CUSTOMER_COLUMNS, Table


def parse_changes(changes: DataFrame, table: Table) -> DataFrame:
    """Turn payloads into typed columns, plus one text column per unknown source column."""
    # A delete has no "after" image, so its key comes from "before".
    image = F.when(F.col("op") == "d", F.get_json_object("payload", "$.before")).otherwise(
        F.get_json_object("payload", "$.after")
    )
    rows = changes.where(F.col("op").isin("c", "r", "u", "d")).withColumn("image", image)

    found = rows.select(F.explode(F.json_object_keys("image")).alias("k")).distinct().collect()
    unknown = sorted({r.k for r in found} - table.columns.keys())
    values = [
        F.get_json_object("image", f"$['{name}']").cast(dtype).alias(name)
        for name, dtype in [*table.columns.items(), *((u, "string") for u in unknown)]
    ]
    return rows.select(
        *values,
        (F.col("op") == "d").alias("_deleted"),
        F.col("changed_at").alias("_changed_at"),
        F.col("kafka_offset").alias("_offset"),
    )


def _create_if_missing(spark: SparkSession, target: str, like: DataFrame) -> DeltaTable:
    if not DeltaTable.isDeltaTable(spark, target):
        like.limit(0).write.format("delta").save(target)
    return DeltaTable.forPath(spark, target)


def merge_latest(changes: DataFrame, _batch_id: int, table: Table, target: str) -> None:
    """Upsert the last change per key.

    Deleted rows are kept and flagged. If they were removed, replaying an old insert would
    bring them back, because there would be no offset left to compare with.
    """
    newest_first = Window.partitionBy(table.key).orderBy(F.desc("_offset"))
    latest = (
        parse_changes(changes, table)
        .withColumn("n", F.row_number().over(newest_first))
        .where("n = 1")
        .drop("n")
    )
    (
        _create_if_missing(changes.sparkSession, target, latest)
        .alias("t")
        .merge(latest.alias("s"), f"t.{table.key} = s.{table.key}")
        .withSchemaEvolution()  # a new source column becomes a new silver column
        .whenMatchedUpdateAll("s._offset > t._offset")
        .whenNotMatchedInsertAll()
        .execute()
    )


def merge_history(changes: DataFrame, _batch_id: int, target: str) -> None:
    """Slowly changing dimension, type 2: one row per version of a customer."""
    table = TABLES["customers"]
    spark = changes.sparkSession
    parsed = parse_changes(changes, table).select(
        table.key, *TRACKED_CUSTOMER_COLUMNS, "_deleted", "_changed_at", "_offset"
    )
    versions = parsed.where("not _deleted").select(
        table.key,
        *TRACKED_CUSTOMER_COLUMNS,
        F.col("_changed_at").alias("valid_from"),
        F.lit(None).cast("timestamp").alias("valid_to"),
        F.lit(True).alias("is_current"),
        "_offset",
    )
    history = _create_if_missing(spark, target, versions)
    stored = history.toDF()

    # Skip changes that are already included, which happens when a batch is repeated.
    included = stored.groupBy(table.key).agg(F.max("_offset").alias("max_offset"))
    fresh = (
        parsed.join(included, table.key, "left")
        .where("max_offset is null or _offset > max_offset")
        .drop("max_offset")
    )
    # Put the open version of each affected customer in front of its new changes.
    current = (
        stored.where("is_current")
        .join(fresh.select(table.key).distinct(), table.key, "left_semi")
        .select(
            table.key,
            *TRACKED_CUSTOMER_COLUMNS,
            F.lit(False).alias("_deleted"),
            F.col("valid_from").alias("_changed_at"),
            "_offset",
        )
    )
    in_order = Window.partitionBy(table.key).orderBy("_offset")
    state = F.struct("_deleted", *TRACKED_CUSTOMER_COLUMNS)
    chain = (
        current.unionByName(fresh)
        .withColumn("previous", F.lag(state).over(in_order))
        # Drop updates that changed nothing we track.
        .where(F.col("previous").isNull() | ~state.eqNullSafe(F.col("previous")))
        .withColumn("valid_to", F.lead("_changed_at").over(in_order))
        # A delete ends the version before it, but is not a version itself.
        .where("not _deleted")
        .select(
            table.key,
            *TRACKED_CUSTOMER_COLUMNS,
            F.col("_changed_at").alias("valid_from"),
            "valid_to",
            F.col("valid_to").isNull().alias("is_current"),
            "_offset",
        )
    )
    (
        history.alias("t")
        .merge(chain.alias("s"), f"t.{table.key} = s.{table.key} and t._offset = s._offset")
        .whenMatchedUpdate(set={"valid_to": "s.valid_to", "is_current": "s.is_current"})
        .whenNotMatchedInsertAll()
        .execute()
    )


def run(spark: SparkSession) -> None:
    for table in TABLES.values():
        merge = partial(merge_latest, table=table, target=path("silver", table.name))
        _stream(spark, table, f"silver_{table.name}", merge)
    history = partial(merge_history, target=path("silver", "customers_history"))
    _stream(spark, TABLES["customers"], "silver_customers_history", history)


def _stream(spark: SparkSession, table: Table, name: str, merge: Callable) -> None:
    (
        spark.readStream.format("delta")
        .load(path("bronze", "changes"))
        .where(F.col("source_table") == table.name)
        .writeStream.foreachBatch(merge)
        .option("checkpointLocation", checkpoint(name))
        .trigger(availableNow=True)
        .start()
        .awaitTermination()
    )
