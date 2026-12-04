"""Event contract: the schema producers and the silver layer agree on."""

from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("event_type", StringType()),
        StructField("event_ts", StringType()),
        StructField("session_id", StringType()),
        StructField("customer_name", StringType()),
        StructField("customer_email", StringType()),
        StructField("book_id", StringType()),
        StructField("title", StringType()),
        StructField("category", StringType()),
        StructField("price", DoubleType()),
        StructField("quantity", IntegerType()),
    ]
)

VALID_EVENT_TYPES = ["view", "add_to_cart", "purchase"]
