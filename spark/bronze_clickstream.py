"""
B-204 | Mẫu: M-10 | Đọc raw/clickstream/<batch>/access_log.txt -> bóc tách trường bằng regex,
giữ nguyên raw_line + cờ is_parsed -> ghi đè partition vào hive.bronze.clickstream_events.
Owner: Minh | Reviewer: Hoàng
"""

import os
import sys
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    regexp_extract,
    when,
    to_timestamp,
)

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(CURRENT_DIR)
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from spark.bronze_common import (
    get_spark_session,
    add_audit_columns,
    write_bronze_iceberg,
    VALID_BATCHES,
)

# Regex chuẩn bóc tách 9 trường từ log Clickstream
LOG_REGEX = (
    r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\.\d+) \[INFO\] - "
    r"USER_ID: ([^,]+), SESSION_ID: ([^,]+), ORDER_ID: ([^,]+), "
    r"EVENT_TYPE: ([^,]+), PRODUCT_ID: ([^,]+), AMOUNT: ([^,]+), OUTCOME: (.+)$"
)


def load_bronze_clickstream(
    spark: SparkSession,
    batch_id: str,
    raw_base_dir: str = "s3a://lakehouse/raw/clickstream",
    target_table: str = "clickstream_events"
) -> int:
    """Đọc tệp log của batch, bóc tách bằng regex và ghi đè vào bảng Bronze Iceberg."""
    print(f"=== BẮT ĐẦU NẠP BRONZE CLICKSTREAM CHO BATCH: {batch_id} ===")
    source_file_name = "access_log.txt"
    raw_path = os.path.join(raw_base_dir, batch_id, source_file_name).replace("\\", "/")

    print(f"Đường dẫn đọc dữ liệu: {raw_path}")

    # Đọc dạng text để giữ nguyên văn raw_line phục vụ truy vết và reject ở Silver
    raw_df = spark.read.text(raw_path).withColumnRenamed("value", "raw_line")

    parsed_df = raw_df.select(
        col("raw_line"),
        regexp_extract(col("raw_line"), LOG_REGEX, 1).alias("ts_str"),
        regexp_extract(col("raw_line"), LOG_REGEX, 2).alias("user_id"),
        regexp_extract(col("raw_line"), LOG_REGEX, 3).alias("session_id"),
        regexp_extract(col("raw_line"), LOG_REGEX, 4).alias("order_id_raw"),
        regexp_extract(col("raw_line"), LOG_REGEX, 5).alias("event_type"),
        regexp_extract(col("raw_line"), LOG_REGEX, 6).alias("product_id_raw"),
        regexp_extract(col("raw_line"), LOG_REGEX, 7).alias("amount_raw"),
        regexp_extract(col("raw_line"), LOG_REGEX, 8).alias("outcome_raw")
    )

    is_parsed_expr = (col("ts_str") != "") & (col("session_id") != "") & (col("user_id") != "")

    # Đổi giá trị chuỗi "N/A" thành NULL; chỉ ép kiểu amount và event_ts, các cột khác giữ STRING
    clean_df = parsed_df.select(
        col("user_id"),
        col("session_id"),
        when(col("order_id_raw") == "N/A", None).otherwise(col("order_id_raw")).alias("order_id"),
        when(col("product_id_raw") == "N/A", None).otherwise(col("product_id_raw")).alias("product_id"),
        when(col("outcome_raw") == "N/A", None).otherwise(col("outcome_raw")).alias("outcome"),
        col("event_type"),
        when(col("amount_raw") == "N/A", None).otherwise(col("amount_raw").cast("double")).alias("amount"),
        to_timestamp(col("ts_str"), "yyyy-MM-dd HH:mm:ss.SSSSSS").alias("event_ts"),
        col("raw_line"),
        is_parsed_expr.alias("is_parsed")
    )

    bronze_df = add_audit_columns(clean_df, batch_id=batch_id, source_file=source_file_name)

    warehouse_base = os.getenv("WAREHOUSE_PATH", "s3a://lakehouse/").rstrip("/")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS hive.bronze LOCATION '{warehouse_base}/bronze'")

    spark.sql("""
        CREATE TABLE IF NOT EXISTS hive.bronze.clickstream_events (
            user_id STRING,
            session_id STRING,
            order_id STRING,
            product_id STRING,
            outcome STRING,
            event_type STRING,
            amount DOUBLE,
            event_ts TIMESTAMP,
            raw_line STRING,
            is_parsed BOOLEAN,
            batch_id STRING,
            source_file STRING,
            ingested_at TIMESTAMP
        )
        USING iceberg
        PARTITIONED BY (batch_id)
        TBLPROPERTIES ('write.format.default'='parquet')
    """)

    write_bronze_iceberg(bronze_df, table_name=target_table, partition_col="batch_id")

    # Đếm trực tiếp từ partition Iceberg vừa ghi để tránh quét và chạy regex lại trên Raw
    row_count = (
        spark.table(f"hive.bronze.{target_table}")
        .filter(col("batch_id") == batch_id)
        .count()
    )
    print(f"[THÀNH CÔNG] Đã nạp {row_count:,} dòng vào hive.bronze.{target_table} (batch: {batch_id})")
    return row_count


def main():
    parser = argparse.ArgumentParser(description="Nạp Raw Clickstream vào bảng Bronze Iceberg.")
    parser.add_argument(
        "--batch_id",
        required=True,
        choices=VALID_BATCHES + ["all"],
        help=f"Tên batch cần nạp ({', '.join(VALID_BATCHES)}) hoặc 'all' để nạp lần lượt cả 4 batch."
    )
    parser.add_argument(
        "--raw_base_dir",
        default="s3a://lakehouse/raw/clickstream",
        help="Thư mục gốc chứa Raw Clickstream (mặc định: s3a://lakehouse/raw/clickstream)."
    )

    args = parser.parse_args()
    spark = get_spark_session(app_name="BronzeClickstreamLoader")

    try:
        batches_to_run = VALID_BATCHES if args.batch_id == "all" else [args.batch_id]
        total_ingested = 0
        for b in batches_to_run:
            cnt = load_bronze_clickstream(spark, batch_id=b, raw_base_dir=args.raw_base_dir)
            total_ingested += cnt
        print(f"=== TỔNG CỘNG ĐÃ NẠP: {total_ingested:,} DÒNG CHO {len(batches_to_run)} BATCH ===")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
