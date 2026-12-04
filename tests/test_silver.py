import hashlib
import json
from datetime import date, datetime

import pytest
from pyspark.sql import functions as F

from lakehouse.silver import bronze_to_silver, upsert

pytestmark = pytest.mark.spark

SALT = "test-salt"


def event(**overrides) -> str:
    base = {
        "event_id": "e1",
        "event_type": "purchase",
        "event_ts": "2026-12-01T09:30:00+00:00",
        "session_id": "s1",
        "customer_name": "Customer 007",
        "customer_email": "Customer007@Example.com ",
        "book_id": "B001",
        "title": "Pride and Prejudice",
        "category": "Romance",
        "price": 9.99,
        "quantity": 2,
    }
    base.update(overrides)
    return json.dumps(base)


def bronze(spark, *raw_json: str):
    now = datetime(2026, 12, 1, 10, 0)
    return spark.createDataFrame(
        [(r, now) for r in raw_json], "raw_json string, ingested_at timestamp"
    )


def test_valid_event_is_typed_and_partitioned_by_day(spark):
    df = bronze_to_silver(bronze(spark, event()), SALT)
    # Format in Spark (session time zone = UTC) so the test does not depend on the machine's zone.
    row = df.select(
        "event_date", "quantity", F.date_format("event_ts", "yyyy-MM-dd HH:mm").alias("ts")
    ).collect()[0]
    assert row.event_date == date(2026, 12, 1)
    assert row.ts == "2026-12-01 09:30"
    assert row.quantity == 2


def test_personal_data_is_removed_and_replaced_by_a_salted_key(spark):
    df = bronze_to_silver(bronze(spark, event()), SALT)
    assert "customer_email" not in df.columns
    assert "customer_name" not in df.columns

    expected = hashlib.sha256((SALT + "customer007@example.com").encode()).hexdigest()
    assert df.collect()[0].customer_key == expected


def test_same_email_gives_same_key_but_salt_changes_it(spark):
    raw = bronze(spark, event(event_id="e1"), event(event_id="e2"))
    keys = {r.customer_key for r in bronze_to_silver(raw, SALT).collect()}
    assert len(keys) == 1
    other = bronze_to_silver(bronze(spark, event()), "another-salt").collect()[0].customer_key
    assert other not in keys


def test_invalid_events_are_dropped(spark):
    raw = bronze(
        spark,
        event(event_id="ok"),
        event(event_id="bad-type", event_type="refund"),
        event(event_id="no-book", book_id=None),
        event(event_id="bad-ts", event_ts="not a date"),
        event(event_id="neg-price", price=-1.0),
        "{this is not json",
    )
    ids = [r.event_id for r in bronze_to_silver(raw, SALT).collect()]
    assert ids == ["ok"]


def test_duplicates_in_a_batch_are_removed(spark):
    raw = bronze(spark, event(event_id="e1"), event(event_id="e1"), event(event_id="e2"))
    assert bronze_to_silver(raw, SALT).count() == 2


def test_upsert_is_idempotent(spark, tmp_path):
    path = str(tmp_path / "silver")
    batch = bronze_to_silver(bronze(spark, event(event_id="e1"), event(event_id="e2")), SALT)

    upsert(batch, path)
    upsert(batch, path)  # same data again, e.g. a retried micro-batch
    assert spark.read.format("delta").load(path).count() == 2

    upsert(bronze_to_silver(bronze(spark, event(event_id="e3")), SALT), path)
    assert spark.read.format("delta").load(path).count() == 3
