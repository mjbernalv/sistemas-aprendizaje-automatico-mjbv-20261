from curated_ingestion_core2 import run_curated_ingestion
from common_libs2.logger import logger

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext
from pyspark.conf import SparkConf

import sys

def spark_setup(curated_s3_path: str):
    conf = SparkConf()
    conf.set("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    conf.set("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
    conf.set("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
    conf.set("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    conf.set("spark.sql.catalog.glue_catalog.warehouse", curated_s3_path)
    conf.set("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")

    sc = SparkContext(conf=conf)
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session

    return sc, glue_context, spark


def main():
    args = getResolvedOptions(
        sys.argv,
        [
            "JOB_NAME",
            "raw_s3_path",
            "curated_s3_path",
            "target_entity",
            "database_name"
        ]
    )

    sc, glue_context, spark = spark_setup(args["curated_s3_path"])

    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    logger.info(f"[START] Curated ingestion for entity: {args['target_entity']}")

    run_curated_ingestion(
        spark = spark,
        raw_s3_path = args["raw_s3_path"],
        curated_s3_path=args["curated_s3_path"],
        target_entity = args["target_entity"],
        database_name = args["database_name"],
    )

    job.commit()

    logger.info(f"[END] Curated ingestion completed for entity: {args['target_entity']}")


if __name__ == "__main__":
    main()
