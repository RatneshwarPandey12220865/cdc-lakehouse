"""Spark session and table paths."""

import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

LAKE = os.environ.get("LAKE_PATH", "./lake").rstrip("/")
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1"


def path(layer: str, table: str) -> str:
    return f"{LAKE}/{layer}/{table}"


def checkpoint(name: str) -> str:
    return f"{LAKE}/_checkpoints/{name}"


def get_spark(app: str = "lakehouse") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app)
        .master(os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.sql.session.timeZone", "UTC")
        # Small local data: the default of 200 partitions would write many tiny files.
        .config("spark.sql.shuffle.partitions", "4")
        # Delta reads its own table log in 50 tasks by default, which dominated the run time.
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = configure_spark_with_delta_pip(builder, extra_packages=[KAFKA_PACKAGE]).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
