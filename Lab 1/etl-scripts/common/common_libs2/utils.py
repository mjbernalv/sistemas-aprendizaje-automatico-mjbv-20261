from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from urllib.parse import urlparse
from typing import Optional
import boto3
import json
import re


def _watermark_key(s3_path: str, entity: str) -> tuple[str, str]:
    parsed = urlparse(s3_path.rstrip("/") + f"/{entity}/_metadata/last_run.json")
    return parsed.netloc, parsed.path.lstrip("/")


def get_last_ingestion_timestamp(s3_path: str, entity: str) -> Optional[str]:
    """
    Returns the ingestion_timestamp from the last successful run as a
    "YYYY-MM-DD HH:MM:SS" string, or None if no prior run exists (triggers a full load).
    """
    bucket, key = _watermark_key(s3_path, entity)
    try:
        s3 = boto3.client("s3")
        obj = s3.get_object(Bucket = bucket, Key = key)
        data = json.loads(obj["Body"].read())
        return data["last_ingestion_timestamp"]
    except Exception:
        return None


def write_watermark(s3_path: str, entity: str, timestamp: str) -> None:
    """
    Persists the ingestion_timestamp of a completed run to S3 as a metadata file.
    """
    bucket, key = _watermark_key(s3_path, entity)
    try:
        s3 = boto3.client("s3")
        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=json.dumps({"last_ingestion_timestamp": timestamp}),
            ContentType="application/json"
        )
    except Exception:
        pass


def get_latest_partition(entity_path: str) -> Optional[str]:
    """
    Lists all partitions in the given S3 path and returns the latest ingestion_date.
    """
    s3 = boto3.client('s3')
    bucket, prefix = entity_path.replace('s3://', '').split('/', 1)

    response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, Delimiter='/')
    partition_dates = []

    for obj in response.get('CommonPrefixes', []):
        match = re.search(r'ingestion_date=(\d{4}-\d{2}-\d{2})', obj['Prefix'])
        if match:
            partition_dates.append(match.group(1))

    partition_date = max(partition_dates) if partition_dates else None

    return partition_date