from common_libs2.schema_registry import get_output_schema
from common_libs2.constants import PK_MAP, PARTITION_KEY
from common_libs2.transformations import (
    deduplicate_by_primary_key,
    apply_entity_normalization,
    apply_minimum_quality_filters,
    add_curated_metadata,
    reorder_columns
)
from common_libs2.iceberg_manager import create_table, merge_data, validate_referential_integrity
from common_libs2.utils import get_latest_partition
from common_libs2.logger import logger

from pyspark.sql import SparkSession

def run_curated_ingestion(
    spark: SparkSession,
    raw_s3_path: str,
    curated_s3_path: str,
    target_entity: str,
    database_name: str,
) -> None:
    try:
        entity_path = f"{raw_s3_path.rstrip('/')}/{target_entity}/"
        partition_date = get_latest_partition(entity_path)
        
        if partition_date is None:
            logger.warning(f"No partitions found for {target_entity} at path: {entity_path}")
            return

        logger.info(f"[INFO] Reading raw data for {target_entity} from partition: {partition_date}")
        raw_df = spark.read.parquet(f"{entity_path}ingestion_date={partition_date}")

        primary_key = PK_MAP[target_entity]
        table_id = f"tbl{target_entity}"
        table_path = f"{curated_s3_path.rstrip('/')}/{table_id}/"

        logger.info(f"[INFO] Deduplicating data with primary key: {primary_key}")
        deduplicated_df = deduplicate_by_primary_key(raw_df, primary_key)
        logger.info(f"[INFO] Applying entity-specific normalization")
        normalized_df = apply_entity_normalization(deduplicated_df, target_entity)
        logger.info(f"[INFO] Applying minimum quality filters")
        filtered_df = apply_minimum_quality_filters(normalized_df, target_entity)
        logger.info(f"[INFO] Adding curated metadata columns")
        enriched_df = add_curated_metadata(filtered_df)
        logger.info(f"[INFO] Reordering columns to match output schema")
        final_df = reorder_columns(enriched_df, get_output_schema(target_entity))

        logger.info(f"[INFO] {final_df.count()} rows passed quality filters for {target_entity}")

        create_table(spark, table_path, final_df, [PARTITION_KEY], database_name, table_id)
        logger.info(f"[INFO] Created Iceberg table {table_id} in database {database_name} if it did not exist.")

        logger.info(f"[INFO] Validating referential integrity for {target_entity} before writing to Iceberg table.")
        f_check = validate_referential_integrity(spark, database_name, target_entity)
        
        if not f_check:
            raise Exception(f"[ERROR] Referential integrity validation failed for {target_entity}. Aborting write to Iceberg table.")
        
        merge_data(spark, database_name, table_id, final_df, primary_key)
        logger.info(f"[INFO] MERGE INTO {table_id} completed for {target_entity}.")


    except Exception as e:
        raise Exception(f"[ERROR]: Error while executing Curated ingestion job for {target_entity}: {e}")