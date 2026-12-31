import itertools
import json
import shutil

import pytest

from lakehouse.session import get_spark


@pytest.fixture(scope="session")
def spark():
    if shutil.which("java") is None:
        pytest.skip("Spark needs Java")
    session = get_spark("tests")
    session.conf.set("spark.sql.shuffle.partitions", "1")
    yield session
    session.stop()


@pytest.fixture
def bronze(spark, tmp_path):
    """Build a bronze batch from (offset, op, row) tuples."""
    schema = "source_table string, op string, kafka_offset long, payload string"
    numbers = itertools.count()

    def build(table: str, *changes):
        lines = []
        for offset, op, row in changes:
            image = {"before": row, "after": None} if op == "d" else {"before": None, "after": row}
            payload = json.dumps({"op": op, **image})
            fields = (table, op, offset, payload)
            names = ("source_table", "op", "kafka_offset", "payload")
            lines.append(json.dumps(dict(zip(names, fields, strict=True))))
        file = tmp_path / f"bronze-{next(numbers)}.json"
        file.write_text("\n".join(lines), encoding="utf-8")
        return (
            spark.read.schema(schema)
            .json(file.as_uri())
            .selectExpr("*", "timestamp_seconds(1767225600 + kafka_offset) as changed_at")
        )

    return build
