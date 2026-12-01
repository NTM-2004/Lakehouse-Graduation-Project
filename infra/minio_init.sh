#!/bin/sh
set -e

# B-008: Tạo bucket lakehouse, thư mục 4 tầng và đồng bộ dữ liệu Raw cục bộ | Owner: Minh | Reviewer: Hoàng

echo "Configuring MinIO client alias..."
mc alias set local http://minio:9000 "${MINIO_ROOT_USER}" "${MINIO_ROOT_PASSWORD}"

echo "Creating lakehouse bucket and directory structure..."
mc mb -p local/lakehouse
mc mb -p local/lakehouse/raw/csv
mc mb -p local/lakehouse/raw/marketing_funnel
mc mb -p local/lakehouse/raw/clickstream
mc mb -p local/lakehouse/bronze
mc mb -p local/lakehouse/silver
mc mb -p local/lakehouse/gold

# Đồng bộ dữ liệu Raw cục bộ lên MinIO (không dùng --remove để giữ nguyên tệp cũ)
for src in csv marketing_funnel clickstream; do
  if [ -d "/raw_data/${src}" ] && [ -n "$(ls -A "/raw_data/${src}" 2>/dev/null)" ]; then
    echo "Syncing raw/${src} to local/lakehouse/raw/${src}..."
    mc mirror --overwrite --exclude "*.gitkeep" "/raw_data/${src}" "local/lakehouse/raw/${src}"
  fi
done

echo "MinIO buckets and paths ready!"
