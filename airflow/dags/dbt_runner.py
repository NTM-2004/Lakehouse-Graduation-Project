"""
airflow/dags/dbt_runner.py - Điều phối chạy dbt build cho Silver và Gold (B-504)
Tác giả phụ trách: Minh | Reviewer: Hoàng
Trạng thái giao diện: Tạm (T-03: dbt-dremio ghi Iceberg vào nguồn Hive)
Tham chiếu:
- Design Orchestration: Bước Silver, Bước Gold, Mục IV (failed_model, rows_out), Độ tin cậy Mức 1
- Design Build: B-504, Mục IV (Luồng dựng Gold: dimension -> fact -> KPI + GT-01..GT-15)
- Requirement v3: F05, F08, F10, F11, F12
"""

from __future__ import annotations

import json
import os
import subprocess
import time
from typing import Any, Dict, List, Optional

import requests

DBT_PROJECT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt")
DBT_PROFILES_DIR = os.getenv("DBT_PROFILES_DIR", "/opt/airflow/dbt")
DBT_TARGET_PATH = os.getenv("DBT_TARGET_PATH", "").strip()
DBT_BIN = os.getenv("DBT_BIN", "dbt")

# Thứ tự dựng Gold theo Design Build (R241-R243)
GOLD_DIMENSIONS = ["dim_customer", "dim_product", "dim_seller", "dim_date"]
GOLD_FACTS = ["fact_order", "fact_order_item", "fact_lead", "fact_session"]
GOLD_KPIS = [
    "kpi_sales_month",
    "kpi_sales_state_month",
    "kpi_delivery_month",
    "kpi_delivery_state_month",
    "kpi_lead_month",
    "kpi_lead_origin",
    "kpi_funnel_day",
    "kpi_funnel_month",
]

SILVER_TABLES = [
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
    "customers",
    "products",
    "sellers",
    "product_category_translation",
    "geolocation",
    "leads",
    "clickstream_events",
]
# 5 bảng tĩnh chỉ có dữ liệu ở batch bulk; 3 batch tăng trưởng (2018-06..08) không cần dựng lại
BULK_BATCH_ID = "bulk_2016-09_2018-05"
FINAL_BATCH_ID = "2018-08"
SILVER_STATIC_TABLES = [
    "customers",
    "products",
    "sellers",
    "product_category_translation",
    "geolocation",
]
SILVER_STATIC_MODELS = [
    "customers",
    "customers_rejects",
    "products",
    "products_rejects",
    "sellers",
    "sellers_rejects",
    "product_category_translation",
    "product_category_translation_rejects",
    "geolocation",
]
GOLD_TABLES = GOLD_DIMENSIONS + GOLD_FACTS + GOLD_KPIS


class DbtStepFailedError(RuntimeError):
    """Lỗi khi chạy dbt build, mang theo tên model dbt gây lỗi để ghi ops_batch_run."""

    def __init__(self, message: str, failed_model: Optional[str] = None):
        super().__init__(message)
        self.failed_model = failed_model


def _resolve_target_dir(project_dir: str = DBT_PROJECT_DIR) -> str:
    """Xác định thư mục target của dbt (ưu tiên DBT_TARGET_PATH để tránh I/O bind mount Windows)."""
    target_env = os.getenv("DBT_TARGET_PATH", DBT_TARGET_PATH).strip()
    if not target_env:
        return os.path.join(project_dir, "target")
    return target_env if os.path.isabs(target_env) else os.path.join(project_dir, target_env)


def _extract_failed_model(project_dir: str = DBT_PROJECT_DIR) -> Optional[str]:
    """
    Đọc run_results.json trong thư mục target của dbt để trích xuất tên model dbt đầu tiên gây lỗi (error/fail).
    """
    target_dir = _resolve_target_dir(project_dir=project_dir)
    results_path = os.path.join(target_dir, "run_results.json")
    manifest_path = os.path.join(target_dir, "manifest.json")
    if not os.path.exists(results_path):
        return None

    try:
        with open(results_path, "r", encoding="utf-8") as f:
            run_results = json.load(f)
    except (OSError, ValueError):
        return None

    manifest_nodes: Dict[str, Any] = {}
    if os.path.exists(manifest_path):
        try:
            with open(manifest_path, "r", encoding="utf-8") as f:
                manifest_nodes = json.load(f).get("nodes", {})
        except (OSError, ValueError):
            manifest_nodes = {}

    for item in run_results.get("results", []):
        status = str(item.get("status", "")).lower()
        if status in ("error", "fail", "runtime error"):
            unique_id = item.get("unique_id", "")
            node = manifest_nodes.get(unique_id, {})
            resource_type = node.get("resource_type")

            if resource_type == "model":
                return node.get("name") or unique_id.split(".")[-1]

            if resource_type == "test":
                attached = node.get("attached_node")
                if attached and attached in manifest_nodes:
                    return manifest_nodes[attached].get("name") or attached.split(".")[-1]
                return node.get("name") or unique_id.split(".")[-1]

            if unique_id:
                return unique_id.split(".")[-1]
    return None


def _run_dbt_cli(
    subcommand: List[str],
    batch_id: str,
    project_dir: str = DBT_PROJECT_DIR,
    profiles_dir: str = DBT_PROFILES_DIR,
) -> subprocess.CompletedProcess:
    """Chạy lệnh dbt với tham số batch_id và cờ --fail-fast (dừng ngay ở model lỗi)."""
    vars_json = json.dumps({"batch_id": batch_id})
    cmd = [
        DBT_BIN,
        *subcommand,
        "--no-partial-parse",
        "--project-dir",
        project_dir,
        "--profiles-dir",
        profiles_dir,
        "--vars",
        vars_json,
    ]
    target_env = os.getenv("DBT_TARGET_PATH", DBT_TARGET_PATH).strip()
    if target_env:
        cmd.extend(["--target-path", target_env])
    result = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        failed_model = _extract_failed_model(project_dir=project_dir)
        err_tail = (result.stdout or result.stderr or "").strip()[-2000:]
        raise DbtStepFailedError(
            f"[DBT LỖI] Lệnh '{' '.join(subcommand)}' (batch={batch_id}) thất bại "
            f"(model lỗi: {failed_model}).\n--- Chi tiết ---\n{err_tail}",
            failed_model=failed_model,
        )
    return result


def run_dbt_silver(
    batch_id: str,
    simulate_fail_model: Optional[str] = None,
    project_dir: str = DBT_PROJECT_DIR,
    profiles_dir: str = DBT_PROFILES_DIR,
) -> Dict[str, Any]:
    """
    Bước Silver (B-301 đến B-323):
    - Hỗ trợ công tắc gây lỗi cố ý cho kịch bản kiểm thử F11.
    - Nạp seed cần thiết (B-014..B-017).
    - Chạy dbt build --select path:models/silver --fail-fast, truyền batch_id.
    """
    sim_model = (simulate_fail_model or os.getenv("LAKEHOUSE_SIMULATE_DBT_FAILURE", "")).strip()
    if sim_model and sim_model.startswith("silver."):
        target = sim_model.split(".", 1)[1]
        raise DbtStepFailedError(
            f"[F11 SIMULATE FAILURE] Gây lỗi cố ý tại model Silver '{target}' (batch={batch_id}).",
            failed_model=target,
        )

    # Gộp seed + Silver trong 1 lệnh dbt build để bỏ 1 lần khởi động/parse CLI (vẫn giữ --no-partial-parse).
    # Loại trừ gold_gt* khỏi bước Silver vì một số test Gold (vd: gold_gt04, gt05, gt07, gt08)
    # tham chiếu cả bảng Silver lẫn Gold; chúng sẽ chạy ở bước run_dbt_gold sau khi Gold được dựng.
    # Ở 3 batch tăng trưởng (2018-06..08), bỏ dựng lại 9 model tĩnh (5 bảng tĩnh + 4 rejects tĩnh)
    # vì dữ liệu của chúng chỉ có ở batch bulk và không đổi qua các batch sau.
    excludes = ["gold_gt*"]
    if batch_id != BULK_BATCH_ID:
        excludes.extend(SILVER_STATIC_MODELS)

    _run_dbt_cli(
        [
            "build",
            "--select",
            "resource_type:seed",
            "path:models/silver",
            "--exclude",
            *excludes,
            "--fail-fast",
        ],
        batch_id=batch_id,
        project_dir=project_dir,
        profiles_dir=profiles_dir,
    )

    # Ở batch cuối (2018-08), chạy bổ sung dbt test cho 5 bảng tĩnh (không dựng lại bảng)
    # để đảm bảo mọi kiểm thử is_final_batch() (như AN-10..AN-12) đều được chạy đầy đủ.
    if batch_id == FINAL_BATCH_ID:
        _run_dbt_cli(
            [
                "test",
                "--select",
                *SILVER_STATIC_TABLES,
                "--exclude",
                "gold_gt*",
                "--fail-fast",
            ],
            batch_id=batch_id,
            project_dir=project_dir,
            profiles_dir=profiles_dir,
        )
    return {"stage": "silver", "batch_id": batch_id, "status": "ok"}


def _query_dremio_tables_row_count(
    session: requests.Session,
    base_url: str,
    schema: str,
    tables: List[str],
    catalog: str = "hive",
    poll_timeout: float = 120.0,
) -> int:
    """Truy vấn tổng COUNT(*) của danh sách bảng cùng schema trong 1 job SQL qua Dremio REST API."""
    if not tables:
        return 0
    subqueries = "\n    UNION ALL\n    ".join(
        f'SELECT COUNT(*) AS cnt FROM "{catalog}"."{schema}"."{tbl}"'
        for tbl in tables
    )
    sql = f"SELECT SUM(cnt) AS cnt FROM (\n    {subqueries}\n) AS t"
    resp = session.post(f"{base_url}/api/v3/sql", json={"sql": sql}, timeout=60)
    resp.raise_for_status()
    job_id = resp.json()["id"]

    deadline = time.time() + poll_timeout
    while time.time() < deadline:
        status_resp = session.get(f"{base_url}/api/v3/job/{job_id}", timeout=30)
        status_resp.raise_for_status()
        state = status_resp.json().get("jobState")
        if state == "COMPLETED":
            res_resp = session.get(f"{base_url}/api/v3/job/{job_id}/results?offset=0&limit=1", timeout=30)
            res_resp.raise_for_status()
            rows = res_resp.json().get("rows", [])
            if not rows or rows[0].get("cnt") is None:
                return 0
            return int(rows[0]["cnt"])
        if state in ("FAILED", "CANCELED", "CANCELLED"):
            raise RuntimeError(f"Dremio job {job_id} thất bại khi đếm tầng {schema}: {status_resp.text}")
        time.sleep(0.25)

    raise TimeoutError(f"Quá thời gian chờ Dremio đếm dòng tầng {schema} ({poll_timeout:.0f}s)")


def compute_rows_out() -> int:
    """
    Tính rows_out theo Design Orchestration & Design Build (B-504):
    Tổng số dòng của tất cả bảng Silver (11 bảng) và bảng Gold (16 bảng).
    Gom thành 2 câu SQL (1 câu Silver + 1 câu Gold) để tránh 27 lần poll REST API lẻ.
    """
    host = os.getenv("DREMIO_HOST", "dremio")
    port = os.getenv("DREMIO_PORT", "9047")
    user = os.getenv("DREMIO_ADMIN_USER", "").strip()
    password = os.getenv("DREMIO_ADMIN_PASSWORD", "").strip()
    if not user or not password:
        raise RuntimeError("Thiếu biến môi trường DREMIO_ADMIN_USER hoặc DREMIO_ADMIN_PASSWORD.")
    base_url = f"http://{host}:{port}"

    session = requests.Session()
    login_resp = session.post(
        f"{base_url}/apiv2/login",
        json={"userName": user, "password": password},
        timeout=30,
    )
    login_resp.raise_for_status()
    token = login_resp.json()["token"]
    session.headers.update({"Authorization": f"_dremio{token}"})

    silver_total = _query_dremio_tables_row_count(session, base_url, "silver", SILVER_TABLES)
    gold_total = _query_dremio_tables_row_count(session, base_url, "gold", GOLD_TABLES)
    return silver_total + gold_total


def run_dbt_gold(
    batch_id: str,
    simulate_fail_model: Optional[str] = None,
    project_dir: str = DBT_PROJECT_DIR,
    profiles_dir: str = DBT_PROFILES_DIR,
) -> Dict[str, Any]:
    """
    Bước Gold (B-401 đến B-431) theo đúng 3 chặng trong Design Build (R241-R243):
    1. Dimension (B-401..B-404) kèm kiểm thử trực tiếp
    2. Fact (B-405..B-408) kèm kiểm thử trực tiếp
    3. 8 bảng KPI (B-409..B-416) và kiểm thử liên bảng GT-01..GT-15 (B-417..B-431)
    Sau đó tính tổng dòng rows_out (Silver + Gold). Nếu lỗi trước khi dựng xong -> rows_out là None.
    """
    sim_model = (simulate_fail_model or os.getenv("LAKEHOUSE_SIMULATE_DBT_FAILURE", "")).strip()
    if sim_model and sim_model.startswith("gold."):
        target = sim_model.split(".", 1)[1]
        raise DbtStepFailedError(
            f"[F11 SIMULATE FAILURE] Gây lỗi cố ý tại model Gold '{target}' (batch={batch_id}).",
            failed_model=target,
        )

    # Chặng 1: Dimensions (dùng --indirect-selection empty để tránh kéo singular test liên bảng trước khi dựng KPI)
    _run_dbt_cli(
        ["build", "--select", *GOLD_DIMENSIONS, "--indirect-selection", "empty", "--fail-fast"],
        batch_id=batch_id,
        project_dir=project_dir,
        profiles_dir=profiles_dir,
    )
    # Chặng 2: Facts (dùng --indirect-selection empty để tránh kéo gold_gt01/gt11/gt12 đọc KPI ở Chặng 3)
    _run_dbt_cli(
        ["build", "--select", *GOLD_FACTS, "--indirect-selection", "empty", "--fail-fast"],
        batch_id=batch_id,
        project_dir=project_dir,
        profiles_dir=profiles_dir,
    )
    # Chặng 3 (R243): Dựng 8 bảng KPI và chạy trọn bộ kiểm thử liên bảng Gold GT-01..GT-15 trong 1 lệnh
    _run_dbt_cli(
        ["build", "--select", *GOLD_KPIS, "gold_gt*", "--fail-fast"],
        batch_id=batch_id,
        project_dir=project_dir,
        profiles_dir=profiles_dir,
    )

    rows_out = compute_rows_out()
    return {"stage": "gold", "batch_id": batch_id, "status": "ok", "rows_out": rows_out}
