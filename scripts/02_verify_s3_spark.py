import os
from dotenv import load_dotenv
from pyspark.sql import SparkSession

load_dotenv()

spark = (
    SparkSession.builder
    .appName("verify-s3-spark")
    .getOrCreate()
)
print("Spark version:", spark.version)
print("Spark UI available at: http://localhost:4040")
print("S3 bucket configured:", os.getenv("S3_BUCKET", "<not set>"))
spark.stop()
