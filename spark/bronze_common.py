"""
B-201 | Thư viện Spark dùng chung cho tầng Bronze: khởi tạo SparkSession Iceberg/MinIO,
gắn 3 cột truy vết (batch_id, source_file, ingested_at) và ghi đè theo partition batch_id.
Owner: Minh | Reviewer: Hoàng
"""

import os
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import lit, current_timestamp

BATCH_BULK = "bulk_2016-09_2018-05"
BATCH_2018_06 = "2018-06"
BATCH_2018_07 = "2018-07"
BATCH_2018_08 = "2018-08"
VALID_BATCHES = [BATCH_BULK, BATCH_2018_06, BATCH_2018_07, BATCH_2018_08]


def get_spark_session(app_name: str = "BronzeIngestion") -> SparkSession:
    """Khởi tạo SparkSession kết nối Iceberg catalog (Hive Metastore) và MinIO S3A."""
    builder = (
        SparkSession.builder
        .appName(app_name)
        # Bổ sung cấu hình mặc định phòng trường hợp chạy không kèm spark-defaults.conf
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.defaultCatalog", "hive")
        .config("spark.sql.catalog.hive", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.hive.type", "hive")
        .config("spark.sql.catalog.hive.uri", os.getenv("HIVE_METASTORE_URI", "thrift://hive-metastore:9083"))
        .config("spark.sql.catalog.hive.warehouse", os.getenv("WAREHOUSE_PATH", "s3a://lakehouse/"))
        .config("spark.sql.catalog.hive.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.sql.catalog.hive.s3.endpoint", os.getenv("MINIO_ENDPOINT", "http://minio:9000"))
        .config("spark.sql.catalog.hive.s3.path-style-access", "true")
        .config("spark.hadoop.fs.s3a.endpoint", os.getenv("MINIO_ENDPOINT", "http://minio:9000"))
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "com.amazonaws.auth.EnvironmentVariableCredentialsProvider")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    return builder.getOrCreate()


def add_audit_columns(df: DataFrame, batch_id: str, source_file: str) -> DataFrame:
    """Gắn 3 cột truy vết (batch_id, source_file, ingested_at) cho mọi bảng Bronze."""
    return (
        df.withColumn("batch_id", lit(batch_id))
          .withColumn("source_file", lit(source_file))
          .withColumn("ingested_at", current_timestamp())
    )


def write_bronze_iceberg(
    df: DataFrame,
    table_name: str,
    partition_col: str = "batch_id",
    catalog: str = "hive",
    db_name: str = "bronze"
) -> None:
    """Ghi đè đúng partition batch_id vào bảng Iceberg (idempotent khi chạy lại batch)."""
    full_table_name = f"{catalog}.{db_name}.{table_name}"
    spark = df.sparkSession

    # Tạo sẵn schema trỏ vào MinIO để tránh rơi về đường dẫn cục bộ mặc định
    warehouse_base = os.getenv("WAREHOUSE_PATH", "s3a://lakehouse/").rstrip("/")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {catalog}.{db_name} LOCATION '{warehouse_base}/{db_name}'")

    (
        df.writeTo(full_table_name)
          .tableProperty("write.format.default", "parquet")
          .overwritePartitions()
    )
    print(f"[OK] Đã ghi đè partition {partition_col} vào bảng Iceberg {full_table_name}")
