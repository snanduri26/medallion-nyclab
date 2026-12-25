"""Shared SparkSession for every job: Iceberg + AWS Glue catalog + S3.

Credentials, region and bucket come from the environment set by
`source ~/de-lab/env.sh` (AWS_PROFILE, AWS_REGION, BUCKET). Nothing secret lives in code.
"""
import os
from pyspark.sql import SparkSession

ICEBERG_VERSION = "1.11.0"
PACKAGES = ",".join([
    f"org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:{ICEBERG_VERSION}",  # Iceberg for Spark 3.5
    f"org.apache.iceberg:iceberg-aws-bundle:{ICEBERG_VERSION}",              # Glue + S3 client (AWS SDK v2)
])


def get_spark(app_name: str) -> SparkSession:
    bucket = os.environ["BUCKET"]
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")                          # driver + executor in one process, one task slot per core
        .config("spark.driver.memory", "8g")         # must be set before the JVM starts
        .config("spark.jars.packages", PACKAGES)     # downloaded once, cached in ~/.ivy2
        .config("spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")  # MERGE INTO, CALL ...
        .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lakehouse.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
        .config("spark.sql.catalog.lakehouse.warehouse", f"s3://{bucket}/warehouse")   # table root in S3
        .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .getOrCreate()
    )
