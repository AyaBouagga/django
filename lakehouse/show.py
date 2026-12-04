"""Print the gold tables (a quick look at the results)."""

from __future__ import annotations

from pyspark.sql import functions as F

from lakehouse.config import get_settings
from lakehouse.spark import get_spark


def main() -> int:
    settings = get_settings()
    spark = get_spark("show")

    print("\nRevenue by category (all days)")
    (
        spark.read.format("delta")
        .load(settings.table("gold", "daily_category_sales"))
        .groupBy("category")
        .agg(F.sum("orders").alias("orders"), F.round(F.sum("revenue"), 2).alias("revenue"))
        .orderBy(F.desc("revenue"))
        .show(truncate=False)
    )

    print("Top books by purchases")
    (
        spark.read.format("delta")
        .load(settings.table("gold", "book_funnel"))
        .groupBy("title")
        .agg(
            F.sum("views").alias("views"),
            F.sum("purchases").alias("purchases"),
            F.round(F.sum("purchases") / F.sum("views"), 3).alias("conversion"),
        )
        .orderBy(F.desc("purchases"))
        .show(10, truncate=False)
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
