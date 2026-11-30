"""
airflow/dags/dremio_refresh.py - Làm mới siêu dữ liệu Gold và Reflection trên Dremio (B-505)
Tác giả phụ trách: Minh | Reviewer: Kiên
Trạng thái giao diện: Tạm (T-04: Dremio thấy dữ liệu mới, T-05: Reflection sau khi dbt dựng lại bảng)
Tham chiếu:
- Design Serving: Mục II (Nội dung Làm mới Dremio, Reflection)
- Design Orchestration: Bước Làm mới Dremio (chỉ chạy khi cả Silver và Gold đạt)
- Requirement v3: F13
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import os
import time
from typing import Any, Dict, List

import requests

DREMIO_CATALOG = os.getenv("DREMIO_CATALOG", "hive")

GOLD_TABLES = [
    "dim_customer",
    "dim_product",
    "dim_seller",
    "dim_date",
    "fact_order",
    "fact_order_item",
    "fact_lead",
    "fact_session",
    "kpi_sales_month",
    "kpi_sales_state_month",
    "kpi_delivery_month",
    "kpi_delivery_state_month",
    "kpi_lead_month",
    "kpi_lead_origin",
    "kpi_funnel_day",
    "kpi_funnel_month",
]


def _dremio_base_url() -> str:
    host = os.getenv("DREMIO_HOST", "dremio")
    port = os.getenv("DREMIO_PORT", "9047")
    return f"http://{host}:{port}"


def _login_dremio() -> requests.Session:
    """Đăng nhập Dremio REST API bằng tài khoản quản trị từ biến môi trường (không viết cứng mật khẩu)."""
    base_url = _dremio_base_url()
    user = os.getenv("DREMIO_ADMIN_USER", "").strip()
    password = os.getenv("DREMIO_ADMIN_PASSWORD", "").strip()
    if not user or not password:
        raise RuntimeError("Thiếu biến môi trường DREMIO_ADMIN_USER hoặc DREMIO_ADMIN_PASSWORD.")

    session = requests.Session()
    resp = session.post(
        f"{base_url}/apiv2/login",
        json={"userName": user, "password": password},
        timeout=30,
    )
    resp.raise_for_status()
    token = resp.json()["token"]
    session.headers.update({"Authorization": f"_dremio{token}"})
    return session


def _run_dremio_sql(session: requests.Session, sql: str, poll_timeout: int = 180) -> Dict[str, Any]:
    """Gửi câu lệnh SQL lên Dremio REST API và chờ hoàn tất."""
    base_url = _dremio_base_url()
    resp = session.post(f"{base_url}/api/v3/sql", json={"sql": sql}, timeout=60)
    resp.raise_for_status()
    job_id = resp.json()["id"]

    deadline = time.time() + poll_timeout
    while time.time() < deadline:
        status_resp = session.get(f"{base_url}/api/v3/job/{job_id}", timeout=30)
        status_resp.raise_for_status()
        payload = status_resp.json()
        state = payload.get("jobState")
        if state == "COMPLETED":
            return {"job_id": job_id, "state": state}
        if state in ("FAILED", "CANCELED", "CANCELLED"):
            raise RuntimeError(
                f"[DREMIO SQL LỖI] Job {job_id} ({state}) cho lệnh: {sql}\n"
                f"Chi tiết: {payload.get('errorMessage', status_resp.text)}"
            )
        time.sleep(0.3)

    raise TimeoutError(f"[DREMIO TIMEOUT] Quá {poll_timeout}s chờ lệnh SQL: {sql}")


def _query_dremio_rows(
    session: requests.Session,
    sql: str,
    poll_timeout: int = 180,
) -> List[Dict[str, Any]]:
    """Chạy truy vấn SQL trên Dremio REST API và đọc toàn bộ dòng kết quả."""
    base_url = _dremio_base_url()
    job_info = _run_dremio_sql(session, sql, poll_timeout=poll_timeout)
    job_id = job_info["job_id"]

    rows: List[Dict[str, Any]] = []
    offset = 0
    limit = 500
    while True:
        res_resp = session.get(
            f"{base_url}/api/v3/job/{job_id}/results?offset={offset}&limit={limit}",
            timeout=30,
        )
        res_resp.raise_for_status()
        batch = res_resp.json().get("rows", [])
        rows.extend(batch)
        if len(batch) < limit:
            break
        offset += limit
    return rows


def refresh_gold_metadata(
    session: requests.Session,
    tables: List[str] = GOLD_TABLES,
    catalog: str = DREMIO_CATALOG,
    max_workers: int = 4,
) -> List[str]:
    """
    Việc thứ nhất (Design Serving): Làm mới siêu dữ liệu các bảng Gold
    để Dremio thấy snapshot Iceberg mới. Không làm mới Silver, Bronze.
    Chạy song song nhẹ (mặc định 4 luồng) vì ALTER PDS chỉ cập nhật con trỏ metadata.
    """
    if not tables:
        return []

    def _refresh_one(table: str) -> str:
        sql = f'ALTER PDS "{catalog}"."gold"."{table}" REFRESH METADATA FORCE UPDATE'
        _run_dremio_sql(session, sql)
        return f"{catalog}.gold.{table}"

    worker_count = max(1, min(max_workers, len(tables)))
    with ThreadPoolExecutor(max_workers=worker_count) as executor:
        return list(executor.map(_refresh_one, tables))


def refresh_gold_reflections(
    session: requests.Session,
    tables: List[str] = GOLD_TABLES,
    catalog: str = DREMIO_CATALOG,
) -> List[str]:
    """
    Việc thứ hai (Design Serving): Làm mới các Reflection phụ thuộc bảng Gold
    sau khi siêu dữ liệu bảng Gold đã được cập nhật.
    Tương thích Dremio OSS 25.0:
    - Liệt kê Reflection đang bật qua bảng hệ thống sys.reflections (GET /api/v3/reflection trả 405).
    - Kích hoạt làm mới qua REST API POST /api/v3/catalog/{dataset_id}/refresh (trả 204 No Content).
    """
    base_url = _dremio_base_url()
    refreshed_datasets: List[str] = []

    reflection_rows = _query_dremio_rows(
        session,
        "SELECT DISTINCT dataset_id FROM sys.reflections WHERE status != 'DISABLED'",
    )
    active_dataset_ids = {
        row.get("dataset_id")
        for row in reflection_rows
        if row.get("dataset_id")
    }

    if not active_dataset_ids:
        return refreshed_datasets

    for table in tables:
        catalog_path = f"{catalog}/gold/{table}"
        ds_resp = session.get(f"{base_url}/api/v3/catalog/by-path/{catalog_path}", timeout=30)
        if ds_resp.status_code != 200:
            continue
        ds_id = ds_resp.json().get("id")
        if ds_id in active_dataset_ids:
            refresh_resp = session.post(f"{base_url}/api/v3/catalog/{ds_id}/refresh", timeout=60)
            if refresh_resp.status_code not in (200, 202, 204):
                refresh_resp.raise_for_status()
            refreshed_datasets.append(f"{catalog}.gold.{table}")

    return refreshed_datasets


def refresh_gold_and_reflections(
    tables: List[str] = GOLD_TABLES,
    catalog: str = DREMIO_CATALOG,
) -> Dict[str, Any]:
    """
    Hàm công khai gọi bởi Airflow DAG (B-506):
    1. Làm mới metadata toàn bộ bảng Gold.
    2. Làm mới các Reflection liên quan tới bảng Gold.
    """
    session = _login_dremio()
    metadata_refreshed = refresh_gold_metadata(session, tables=tables, catalog=catalog)
    reflections_refreshed = refresh_gold_reflections(session, tables=tables, catalog=catalog)
    return {
        "metadata_refreshed_count": len(metadata_refreshed),
        "reflections_refreshed_count": len(reflections_refreshed),
        "reflections_refreshed": reflections_refreshed,
    }
