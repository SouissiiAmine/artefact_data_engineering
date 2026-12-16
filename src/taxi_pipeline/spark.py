"""SparkSession factory: Delta Lake + S3A (MinIO) configuration in one place."""
from __future__ import annotations

from pyspark.sql import SparkSession

from taxi_pipeline.config import Settings, load_settings


def get_spark(app_name: str, settings: Settings | None = None) -> SparkSession:
    """Session for the jobs. Master and driver memory come from spark-submit (Airflow connection)."""
    s = settings or load_settings()
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", s.s3_endpoint_url)
        .config("spark.hadoop.fs.s3a.access.key", s.aws_access_key_id)
        .config("spark.hadoop.fs.s3a.secret.key", s.aws_secret_access_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(s.s3_endpoint_url.startswith("https")).lower())
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        # Source timestamps are naive local times: keep them as written, with no timezone shift.
        .config("spark.sql.session.timeZone", "UTC")
        # Small data on one machine: the default of 200 shuffle partitions only adds overhead.
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
