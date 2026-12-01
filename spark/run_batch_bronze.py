"""
spark/run_batch_bronze.py - Điểm vào gộp 3 tác vụ nạp Bronze trong cùng 1 SparkSession (B-503)
Tác giả phụ trách: Minh | Reviewer: Hoàng
Tham chiếu:
- Design Build: B-503, B-202 (bronze_csv), B-203 (bronze_marketing), B-204 (bronze_clickstream)
- Requirement v3: F03, F04, R137 (trần RAM container spark 2048M)

Mục đích tối ưu:
- Giữ nguyên hoàn toàn 3 module nạp nguồn tách biệt theo phân công nhóm (Kiên, Hoàng, Minh).
- Khởi tạo duy nhất 1 SparkSession (1 JVM) cho mỗi batch rồi gọi tuần tự:
  1. load_bronze_csv (B-202)
  2. load_bronze_marketing (B-203)
  3. load_bronze_clickstream (B-204)
- Cắt 2 lần khởi động JVM + tải JAR Iceberg/S3A lặp lại mỗi batch mà không tăng áp lực RAM.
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
