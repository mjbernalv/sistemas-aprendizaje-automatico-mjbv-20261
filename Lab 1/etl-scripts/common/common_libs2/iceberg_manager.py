from pyspark.sql.types import StructType, DecimalType
from pyspark.sql import SparkSession
from pyspark.sql import DataFrame
from typing import List

from common_libs2.constants import TYPE_MAP
from common_libs2.logger import logger

def _schema_to_ddl(schema: StructType) -> str:
    ddl_parts = []
    for f in schema.fields:
        ddl_t = f.simpleString().upper()
        if isinstance(f.dataType, DecimalType):
            ddl_t = f"DECIMAL({f.dataType.precision},{f.dataType.scale})"
        else:
            for dtype, sql_type in TYPE_MAP.items():
                if isinstance(f.dataType, dtype):
                    ddl_t = sql_type
                    break
        null_sql = "" if f.nullable else " NOT NULL"
        ddl_parts.append(f"`{f.name}` {ddl_t}{null_sql}".strip())

    return ",\n ".join(ddl_parts)

def create_table(spark: SparkSession, location: str, df: DataFrame, partition_keys: List[str], catalog_database: str, catalog_table: str) -> None:
    schema = _schema_to_ddl(df.schema)
    query = f"""
        CREATE TABLE IF NOT EXISTS `glue_catalog`.`{catalog_database}`.`{catalog_table}` ({schema})
        USING ICEBERG
        LOCATION '{location}'
        PARTITIONED BY ({', '.join(partition_keys)})
        TBLPROPERTIES (
            'format-version'='2',
            'write.format.default'='parquet',
            'write.target-file-size-bytes'='5368709120',
            'write.parquet.compression'='gzip',
            'write.delete.isolation.level'='SERIALIZABLE',
            'write.update.isolation.level'='SERIALIZABLE',
            'write.merge.isolation.level'='SERIALIZABLE'
        )
        """
    logger.info(f"[INFO] Creating table with query: {query}")

    spark.sql(query)

def merge_data(spark: SparkSession, catalog_database: str, catalog_table: str, source_df: DataFrame, primary_key: str) -> None:
    source_df.createOrReplaceTempView("source_data")
    merge_sql = f"""
        MERGE INTO `glue_catalog`.`{catalog_database}`.`{catalog_table}` AS target
        USING source_data AS source
        ON target.{primary_key} = source.{primary_key}
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """
    logger.info(f"[INFO] Executing MERGE with query: {merge_sql}")

    spark.sql(merge_sql)


def validate_referential_integrity(spark: SparkSession, database_name: str, target_entity: str) -> bool:
    if target_entity == "orders":
        cnt = spark.sql(f"""
            SELECT COUNT(*) AS cnt FROM `glue_catalog`.`{database_name}`.`tblorders` o
            WHERE NOT EXISTS (
                SELECT 1 FROM `glue_catalog`.`{database_name}`.`tblcustomers` c
                WHERE c.customer_id = o.customer_id
            )
        """).collect()[0]["cnt"]
        if cnt > 0:
            logger.warning(f"[WARNING] {cnt} orphaned record(s) in tblorders: customer_id not found in tblcustomers")
            return False

    elif target_entity == "order_items":
        orphan_orders = spark.sql(f"""
            SELECT COUNT(*) AS cnt FROM `glue_catalog`.`{database_name}`.`tblorder_items` oi
            WHERE NOT EXISTS (
                SELECT 1 FROM `glue_catalog`.`{database_name}`.`tblorders` o WHERE o.order_id = oi.order_id
            )
        """).collect()[0]["cnt"]
        if orphan_orders > 0:
            logger.warning(
                f"[WARNING] {orphan_orders} orphaned record(s) in tblorder_items: order_id not found in tblorders"
            )
            return False

        orphan_books = spark.sql(f"""
            SELECT COUNT(*) AS cnt FROM `glue_catalog`.`{database_name}`.`tblorder_items` oi
            WHERE NOT EXISTS (
                SELECT 1 FROM `glue_catalog`.`{database_name}`.`tblbooks` b WHERE b.book_id = oi.book_id
            )
        """).collect()[0]["cnt"]
        if orphan_books > 0:
            logger.warning(
                f"[WARNING] {orphan_books} orphaned record(s) in tblorder_items: book_id not found in tblbooks"
            )
            return False

    return True