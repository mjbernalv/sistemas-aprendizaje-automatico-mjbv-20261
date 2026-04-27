from pyspark.sql import DataFrame, SparkSession
from datetime import datetime, timezone
from typing import Callable, Optional

from common_libs2.utils import get_last_ingestion_timestamp, write_watermark
from common_libs2.transformations import add_ingestion_metadata
from common_libs2.logger import logger

def run_raw_ingestion(
    spark: SparkSession,
    source_reader: Callable[[SparkSession, str, str, str, Optional[str]], DataFrame],
    connection_name: str,
    source_table: str,
    target_entity: str,
    s3_target_path: str
) -> None:
    """
    Ejecuta la ingesta hacia zona raw usando un lector inyectado.
    """
    try:
        run_timestamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        last_ts = get_last_ingestion_timestamp(s3_target_path, target_entity)

        logger.info(f"[INFO] Found {last_ts} as last execution timestamp")

        source_df = source_reader(
            spark,
            connection_name,
            source_table,
            target_entity,
            last_ts
        )
        final_df = add_ingestion_metadata(source_df, target_entity)

        logger.info(f"[INFO] Successfully read {source_table} with {final_df.count()} rows")

        (
            final_df.coalesce(1).write
            .mode("append")
            .format("parquet")
            .partitionBy("ingestion_date")
            .save(f"{s3_target_path.rstrip('/')}/{target_entity}/")
        )

        logger.info(f"[INFO] Successfully wrote parquet file to S3")

        write_watermark(s3_target_path, target_entity, run_timestamp)

        logger.info(f"[INFO] Wrote watermark with timestamp {run_timestamp}")

    except Exception as e:
        raise Exception(f"[ERROR]: Error while executing Raw ingestion job: {e}")