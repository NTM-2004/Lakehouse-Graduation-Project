"""
B-503 | Gộp 3 tác vụ nạp Raw -> Bronze (CSV, Marketing, Clickstream) chạy tuần tự trong 1 SparkSession
để tránh khởi động JVM và tải JAR lặp lại 3 lần mỗi batch (giữ RAM dưới giới hạn 2048M).
Owner: Minh | Reviewer: Hoàng
"""

from __future__ import annotations

import argparse
import os
import sys

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(CURRENT_DIR)
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from spark.bronze_clickstream import load_bronze_clickstream
from spark.bronze_common import VALID_BATCHES, get_spark_session
from spark.bronze_csv import load_bronze_csv
from spark.bronze_marketing import load_bronze_marketing


def run_batch_bronze(batch_id: str) -> None:
    """Chạy tuần tự 3 tác vụ nạp Raw -> Bronze trong cùng một SparkSession."""
    spark = get_spark_session(app_name=f"BronzeBatch_{batch_id}")
    try:
        csv_counts = load_bronze_csv(spark, batch_id=batch_id)
        mkt_count = load_bronze_marketing(spark, batch_id=batch_id)
        clk_count = load_bronze_clickstream(spark, batch_id=batch_id)
        total_rows = sum(csv_counts.values()) + mkt_count + clk_count
        print(
            f"=== HOÀN TẤT NẠP BRONZE TOÀN BỘ 3 NGUỒN (batch={batch_id}): "
            f"csv={sum(csv_counts.values()):,}, marketing={mkt_count:,}, "
            f"clickstream={clk_count:,} | tổng={total_rows:,} dòng ==="
        )
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Nạp tuần tự 3 nguồn Raw -> Bronze trong 1 SparkSession (B-503)."
    )
    parser.add_argument(
        "--batch_id",
        required=True,
        choices=VALID_BATCHES,
        help=f"Tên batch cần nạp ({', '.join(VALID_BATCHES)}).",
    )
    args = parser.parse_args()
    try:
        run_batch_bronze(batch_id=args.batch_id)
    except Exception as exc:
        print(f"[LỖI] {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
