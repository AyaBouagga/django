"""Bronze: Kafka -> Delta, raw.

Messages are stored exactly as received (the JSON string plus Kafka metadata). Nothing is
parsed or dropped here, so the silver layer can always be rebuilt from bronze.

    python -m lakehouse.bronze --once    # process what is available, then stop
    python -m lakehouse.bronze           # keep running, micro-batch every 30 seconds
"""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.config import get_settings
from lakehouse.spark import get_spark

log = logging.getLogger("bronze")


def kafka_to_bronze(kafka_df: DataFrame) -> DataFrame:
    """Keep the raw payload and the Kafka coordinates (topic, partition, offset) for lineage."""
    return kafka_df.select(
        F.col("key").cast("string").alias("kafka_key"),
        F.col("value").cast("string").alias("raw_json"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_ts"),
        F.current_timestamp().alias("ingested_at"),
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Stream Kafka events into the bronze table")
    parser.add_argument("--once", action="store_true", help="Process available data, then stop")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    settings = get_settings()
    spark = get_spark("bronze", with_kafka=True)

    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", settings.bootstrap_servers)
        .option("subscribe", settings.topic)
        .option("startingOffsets", "earliest")
        .load()
    )
    writer = (
        kafka_to_bronze(source)
        .writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", settings.checkpoint("bronze_events"))
    )
    writer = (
        writer.trigger(availableNow=True)
        if args.once
        else writer.trigger(processingTime="30 seconds")
    )
    query = writer.start(settings.table("bronze", "events"))
    query.awaitTermination()
    log.info("Bronze stream stopped")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
