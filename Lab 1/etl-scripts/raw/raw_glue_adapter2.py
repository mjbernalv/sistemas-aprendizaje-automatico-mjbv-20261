from raw_ingestion_core2 import run_raw_ingestion
from common_libs2.logger import logger

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.sql import DataFrame, SparkSession
from pyspark.context import SparkContext

from typing import Optional
import sys

sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session

def glue_postgres_reader(
    spark: SparkSession,
    connection_name: str,
    source_table: str,
    target_entity: str,
    last_ingestion_timestamp: Optional[str] = None
) -> DataFrame:
    """
    Lector PostgreSQL usando la conexión administrada en Glue.
    """
    conf = glue_context.extract_jdbc_conf(connection_name)

    url = conf["fullUrl"]
    user = conf["user"]
    password = conf["password"]

    if last_ingestion_timestamp:
        query = f"""
        (SELECT *
         FROM {source_table}
         WHERE updated_at > '{last_ingestion_timestamp}'
        ) AS subq
        """
    else:
        query = source_table

    df = spark.read.format("jdbc") \
        .option("url", url) \
        .option("dbtable", query) \
        .option("user", user) \
        .option("password", password) \
        .option("driver", "org.postgresql.Driver") \
        .load()

    return df


def main():
    args = getResolvedOptions(
        sys.argv,
        [
            "JOB_NAME",
            "connection_name",
            "source_table",
            "target_entity",
            "s3_target_path"
        ]
    )

    logger.info(f"[START] Starting Raw ingestion process for table {args['source_table']}")

    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)
    
    run_raw_ingestion(
        spark = spark,
        source_reader = glue_postgres_reader,
        connection_name = args["connection_name"],
        source_table = args["source_table"],
        target_entity = args["target_entity"],
        s3_target_path = args["s3_target_path"],
    )

    job.commit()

    logger.info(f"[END] Finished Raw ingestion process for table {args['source_table']}")

if __name__ == "__main__":
    main()