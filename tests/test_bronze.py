from datetime import datetime

import pytest

from lakehouse.bronze import kafka_to_bronze

pytestmark = pytest.mark.spark


def test_bronze_keeps_raw_payload_and_kafka_coordinates(spark):
    kafka_df = spark.createDataFrame(
        [
            (
                bytearray(b"session-1"),
                bytearray(b'{"event_id": "e1"}'),
                "bookstore.events",
                2,
                41,
                datetime(2026, 12, 1, 9, 0),
            )
        ],
        "key binary, value binary, topic string, partition int, offset long, timestamp timestamp",
    )

    row = kafka_to_bronze(kafka_df).collect()[0]

    assert row.kafka_key == "session-1"
    assert row.raw_json == '{"event_id": "e1"}'
    assert (row.topic, row.partition, row.offset) == ("bookstore.events", 2, 41)
    assert row.ingested_at is not None
