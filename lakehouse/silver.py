"""Silver: bronze -> clean, validated, deduplicated, pseudonymised events.

- Parses the raw JSON against the event contract (lakehouse/schemas.py).
- Drops invalid events (unknown type, missing ids, bad timestamp, negative price).
- Removes duplicates (at-least-once delivery) on event_id, inside each micro-batch and
  against the table, with a Delta MERGE: re-processing the same data never duplicates rows.
- Replaces the customer's email with a salted SHA-256 key and drops name and email, so
  analysts can count returning customers without ever seeing personal data.

    python -m lakehouse.silver --once
"""

from __future__ import annotations

import argparse
import logging

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from lakehouse.config import get_settings, require_salt
from lakehouse.schemas import EVENT_SCHEMA, VALID_EVENT_TYPES
from lakehouse.spark import get_spark

log = logging.getLogger("silver")


def pseudonymise(value: Column, salt: str) -> Column:
    """Salted SHA-256 of a normalised value: stable for joins, not reversible without the salt."""
    return F.sha2(F.concat(F.lit(salt), F.lower(F.trim(value))), 256)


def bronze_to_silver(bronze_df: DataFrame, salt: str) -> DataFrame:
    parsed = bronze_df.select(
        F.from_json("raw_json", EVENT_SCHEMA).alias("e"), F.col("ingested_at")
    ).select("e.*", "ingested_at")

    typed = parsed.withColumn("event_ts", F.to_timestamp("event_ts"))
    valid = typed.where(
        F.col("event_id").isNotNull()
        & F.col("event_type").isin(VALID_EVENT_TYPES)
        & F.col("session_id").isNotNull()
        & F.col("book_id").isNotNull()
        & F.col("event_ts").isNotNull()
        & (F.col("price") >= 0)
        & (F.col("quantity") >= 1)
    )
    return (
        valid.withColumn("customer_key", pseudonymise(F.col("customer_email"), salt))
        .withColumn("event_date", F.to_date("event_ts"))
        .drop("customer_email", "customer_name")
        .dropDuplicates(["event_id"])
    )


def upsert(batch_df: DataFrame, path: str) -> None:
    """Insert events not already in the silver table (idempotent)."""
    from delta.tables import DeltaTable

    spark = batch_df.sparkSession
    if DeltaTable.isDeltaTable(spark, path):
        (
            DeltaTable.forPath(spark, path)
            .alias("t")
            .merge(
                batch_df.alias("s"),
                "t.event_date = s.event_date AND t.event_id = s.event_id",
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        batch_df.write.format("delta").partitionBy("event_date").save(path)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build the silver table from bronze")
    parser.add_argument("--once", action="store_true", help="Process available data, then stop")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    settings = get_settings()
    salt = require_salt(settings)
    silver_path = settings.table("silver", "events")
    spark = get_spark("silver")

    def process_batch(batch_df: DataFrame, batch_id: int) -> None:
        upsert(bronze_to_silver(batch_df, salt), silver_path)
        log.info("Processed micro-batch %d", batch_id)

    writer = (
        spark.readStream.format("delta")
        .load(settings.table("bronze", "events"))
        .writeStream.foreachBatch(process_batch)
        .option("checkpointLocation", settings.checkpoint("silver_events"))
    )
    writer = (
        writer.trigger(availableNow=True)
        if args.once
        else writer.trigger(processingTime="30 seconds")
    )
    writer.start().awaitTermination()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
