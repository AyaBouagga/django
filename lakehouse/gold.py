"""Gold: business tables computed from silver (batch).

- daily_category_sales: orders, units and revenue per day and category.
- book_funnel: views, add-to-carts, purchases and conversion per day and book.

Gold tables are small and fully recomputed each run, which keeps them simple and always
consistent with silver.

    python -m lakehouse.gold
"""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.config import get_settings
from lakehouse.spark import get_spark

log = logging.getLogger("gold")


def daily_category_sales(silver: DataFrame) -> DataFrame:
    purchases = silver.where(F.col("event_type") == "purchase")
    return purchases.groupBy("event_date", "category").agg(
        F.countDistinct("session_id").alias("orders"),
        F.sum("quantity").alias("units_sold"),
        F.round(F.sum(F.col("price") * F.col("quantity")), 2).alias("revenue"),
    )


def book_funnel(silver: DataFrame) -> DataFrame:
    def count_of(event_type: str):
        return F.count(F.when(F.col("event_type") == event_type, 1))

    funnel = silver.groupBy("event_date", "book_id", "title", "category").agg(
        count_of("view").alias("views"),
        count_of("add_to_cart").alias("add_to_carts"),
        count_of("purchase").alias("purchases"),
    )
    return funnel.withColumn(
        "view_to_purchase_rate",
        F.when(F.col("views") > 0, F.round(F.col("purchases") / F.col("views"), 4)),
    )


def write_table(df: DataFrame, path: str) -> None:
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("event_date")
        .save(path)
    )


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = get_settings()
    spark = get_spark("gold")
    silver = spark.read.format("delta").load(settings.table("silver", "events"))

    write_table(daily_category_sales(silver), settings.table("gold", "daily_category_sales"))
    write_table(book_funnel(silver), settings.table("gold", "book_funnel"))
    log.info("Gold tables written")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
