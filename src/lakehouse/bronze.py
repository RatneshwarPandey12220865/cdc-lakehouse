"""Bronze: every change event, exactly as Debezium sent it, append only."""

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.session import checkpoint, path

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")


def from_kafka(messages: DataFrame) -> DataFrame:
    """Keep the payload as text, so a change to the source schema cannot break bronze."""
    value = F.col("value").cast("string")
    return messages.where(F.col("value").isNotNull()).select(
        F.get_json_object(value, "$.source.table").alias("source_table"),
        F.get_json_object(value, "$.op").alias("op"),
        F.timestamp_millis(F.get_json_object(value, "$.source.ts_ms").cast("long")).alias(
            "changed_at"
        ),
        value.alias("payload"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.current_timestamp().alias("ingested_at"),
    )


def run(spark: SparkSession) -> None:
    messages = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribePattern", r"shop\.public\.(customers|products|orders)")
        .option("startingOffsets", "earliest")
        .load()
    )
    # The checkpoint and the Delta log together make this append exactly once.
    (
        from_kafka(messages)
        .writeStream.format("delta")
        .partitionBy("source_table")
        .option("checkpointLocation", checkpoint("bronze"))
        .trigger(availableNow=True)
        .start(path("bronze", "changes"))
        .awaitTermination()
    )
