from lakehouse.silver import merge_history, merge_latest
from lakehouse.tables import TABLES

CUSTOMERS = TABLES["customers"]


def customer(city="Pune", **extra):
    return {
        "customer_id": 1,
        "name": "Asha Shah",
        "email": "asha@example.com",
        "city": city,
        "segment": "consumer",
        "updated_at": "2026-01-01T00:00:00.123456Z",
        **extra,
    }


def read(spark, target):
    return spark.read.format("delta").load(target)


def test_latest_change_wins_and_replays_do_nothing(spark, bronze, tmp_path):
    target = (tmp_path / "customers").as_uri()
    first = bronze("customers", (1, "c", customer("Pune")), (2, "u", customer("Delhi")))
    second = bronze("customers", (3, "u", customer("Mumbai")))
    # The first batch is repeated after the second, as after a crash.
    for batch in (first, second, first):
        merge_latest(batch, 0, CUSTOMERS, target)
    assert [(r.city, r._offset) for r in read(spark, target).collect()] == [("Mumbai", 3)]


def test_deleted_row_is_flagged_and_an_old_insert_cannot_revive_it(spark, bronze, tmp_path):
    target = (tmp_path / "customers").as_uri()
    insert = bronze("customers", (1, "c", customer()))
    merge_latest(insert, 0, CUSTOMERS, target)
    merge_latest(bronze("customers", (2, "d", {"customer_id": 1})), 1, CUSTOMERS, target)
    merge_latest(insert, 0, CUSTOMERS, target)
    [row] = read(spark, target).collect()
    assert row._deleted


def test_new_source_column_appears_in_silver(spark, bronze, tmp_path):
    target = (tmp_path / "customers").as_uri()
    other = {**customer("Jaipur"), "customer_id": 2}
    merge_latest(bronze("customers", (1, "c", customer()), (2, "c", other)), 0, CUSTOMERS, target)
    changed = bronze("customers", (3, "u", customer(loyalty_tier="gold")))
    merge_latest(changed, 1, CUSTOMERS, target)
    rows = {r.customer_id: r.loyalty_tier for r in read(spark, target).collect()}
    assert rows == {1: "gold", 2: None}


def history(spark, target):
    rows = read(spark, target).orderBy("_offset").collect()
    return [(r.city, r._offset, r.valid_to and r.valid_to.second, r.is_current) for r in rows]


def test_history_keeps_one_row_per_version(spark, bronze, tmp_path):
    target = (tmp_path / "history").as_uri()
    first = bronze(
        "customers",
        (1, "c", customer("Pune")),
        (2, "u", customer("Delhi")),
        (3, "u", customer("Delhi", updated_at="2026-01-02T00:00:00Z")),  # nothing we track
    )
    second = bronze("customers", (4, "u", customer("Mumbai")))
    merge_history(first, 0, target)
    assert history(spark, target) == [("Pune", 1, 2, False), ("Delhi", 2, None, True)]

    expected = [("Pune", 1, 2, False), ("Delhi", 2, 4, False), ("Mumbai", 4, None, True)]
    for batch in (second, second, first):  # repeats change nothing
        merge_history(batch, 1, target)
        assert history(spark, target) == expected


def test_delete_closes_the_last_version(spark, bronze, tmp_path):
    target = (tmp_path / "history").as_uri()
    merge_history(bronze("customers", (1, "c", customer())), 0, target)
    delete = bronze("customers", (5, "d", {"customer_id": 1}))
    for _ in range(2):
        merge_history(delete, 1, target)
        assert history(spark, target) == [("Pune", 1, 5, False)]
