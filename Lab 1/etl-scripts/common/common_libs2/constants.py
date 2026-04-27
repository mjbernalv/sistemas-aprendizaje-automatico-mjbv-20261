from pyspark.sql.types import (
    StringType, IntegerType, LongType, 
    DoubleType, FloatType, BooleanType, 
    DateType, TimestampType
)

TYPE_MAP ={
    StringType: "STRING",
    IntegerType: "INT",
    LongType: "BIGINT",
    DoubleType: "DOUBLE",
    FloatType: "FLOAT",
    BooleanType: "BOOLEAN",
    DateType: "DATE",
    TimestampType: "TIMESTAMP"
}

PK_MAP = {
    "books": "book_id",
    "customers": "customer_id",
    "orders": "order_id",
    "order_items": "order_item_id",
}

PARTITION_KEY = "updated_at"