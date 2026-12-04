from datetime import date

import pytest

from lakehouse.gold import book_funnel, daily_category_sales

pytestmark = pytest.mark.spark

D = date(2026, 12, 1)
COLUMNS = (
    "event_date date, event_type string, session_id string, book_id string, "
    "title string, category string, price double, quantity int"
)


def silver(spark, rows):
    return spark.createDataFrame(rows, COLUMNS)


def test_daily_category_sales(spark):
    rows = [
        (D, "view", "s1", "B001", "Pride and Prejudice", "Romance", 10.0, 1),
        (D, "purchase", "s1", "B001", "Pride and Prejudice", "Romance", 10.0, 2),
        (D, "purchase", "s1", "B006", "Jane Eyre", "Romance", 5.5, 1),
        (D, "purchase", "s2", "B001", "Pride and Prejudice", "Romance", 10.0, 1),
    ]
    row = daily_category_sales(silver(spark, rows)).collect()[0]

    assert row.category == "Romance"
    assert row.orders == 2  # two sessions bought something
    assert row.units_sold == 4
    assert row.revenue == pytest.approx(10.0 * 2 + 5.5 + 10.0)


def test_book_funnel_and_conversion(spark):
    rows = [
        (D, "view", "s1", "B002", "Moby-Dick", "Adventure", 12.5, 1),
        (D, "view", "s2", "B002", "Moby-Dick", "Adventure", 12.5, 1),
        (D, "view", "s3", "B002", "Moby-Dick", "Adventure", 12.5, 1),
        (D, "view", "s4", "B002", "Moby-Dick", "Adventure", 12.5, 1),
        (D, "add_to_cart", "s1", "B002", "Moby-Dick", "Adventure", 12.5, 1),
        (D, "purchase", "s1", "B002", "Moby-Dick", "Adventure", 12.5, 1),
    ]
    row = book_funnel(silver(spark, rows)).collect()[0]

    assert (row.views, row.add_to_carts, row.purchases) == (4, 1, 1)
    assert row.view_to_purchase_rate == pytest.approx(0.25)


def test_conversion_is_null_without_views(spark):
    rows = [(D, "purchase", "s1", "B003", "Frankenstein", "Science Fiction", 8.75, 1)]
    assert book_funnel(silver(spark, rows)).collect()[0].view_to_purchase_rate is None
