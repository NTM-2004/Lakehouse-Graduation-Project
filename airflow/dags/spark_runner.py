"""
B-503 | Gọi các tác vụ Spark (nạp Bronze và Gatekeeper) trong container spark qua docker exec.
Owner: Minh | Reviewer: Hoàng
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import time
from typing import Dict, List, Optional

SPARK_CONTAINER_NAME = os.getenv("SPARK_CONTAINER_NAME", "spark")
SPARK_SCRIPTS_DIR = os.getenv("SPARK_SCRIPTS_DIR", "/home/spark")
SPARK_SUBMIT_BIN = os.getenv("SPARK_SUBMIT_BIN", "/opt/spark/bin/spark-submit")

BRONZE_BATCH_SCRIPT = "run_batch_bronze.py"  # Gộp B-202, B-203, B-204 trong 1 SparkSession (1 JVM)
GATEKEEPER_SCRIPT = "gatekeeper.py"          # B-205


def _exec_in_spark_container(command: List[str], container_name: str = SPARK_CONTAINER_NAME) -> subprocess.CompletedProcess:
    """Chạy lệnh trong container spark qua Docker CLI (Airflow được mount /var/run/docker.sock)."""
    full_cmd = ["docker", "exec", container_name] + command
    return subprocess.run(
        full_cmd,
        capture_output=True,
        text=True,
        check=False,
    )


def kill_stale_spark_processes(
    container_name: str = SPARK_CONTAINER_NAME,
    wait_seconds: float = 2.0,
) -> None:
    """Dừng tiến trình Spark còn sót trước khi chạy/thử lại để tránh tràn giới hạn 2GB RAM của container spark."""
    kill_cmd = [
        "pkill",
        "-9",
        "-f",
        "org.apache.spark.deploy.SparkSubmit|run_batch_bronze.py|bronze_csv.py|bronze_marketing.py|bronze_clickstream.py|gatekeeper.py",
    ]
    res = _exec_in_spark_container(kill_cmd, container_name=container_name)
    if res.returncode == 0 and wait_seconds > 0:
        time.sleep(wait_seconds)


def run_spark_script(
    script_name: str,
    batch_id: str,
    extra_args: Optional[List[str]] = None,
    container_name: str = SPARK_CONTAINER_NAME,
) -> Dict[str, object]:
    """Dọn tiến trình Spark sót rồi chạy spark-submit; ném RuntimeError nếu lỗi để Airflow retry."""
    kill_stale_spark_processes(container_name=container_name)

    script_path = f"{SPARK_SCRIPTS_DIR.rstrip('/')}/{script_name}"
    cmd = [SPARK_SUBMIT_BIN, script_path, "--batch_id", batch_id]
    if extra_args:
        cmd.extend(extra_args)

    result = _exec_in_spark_container(cmd, container_name=container_name)
    if result.returncode != 0:
        err_tail = (result.stderr or result.stdout or "").strip()[-2000:]
        raise RuntimeError(
            f"[SPARK LỖI] Tác vụ '{script_name}' (batch={batch_id}) thất bại "
            f"với mã thoát {result.returncode}.\n--- Chi tiết ---\n{err_tail}"
        )

    return {
        "script": script_name,
        "batch_id": batch_id,
        "returncode": result.returncode,
        "stdout": result.stdout,
        "stderr": result.stderr,
    }


def run_bronze_ingestion(
    batch_id: str,
    container_name: str = SPARK_CONTAINER_NAME,
) -> List[Dict[str, object]]:
    """Chạy run_batch_bronze.py để nạp cả 3 nguồn trong cùng 1 SparkSession."""
    res = run_spark_script(BRONZE_BATCH_SCRIPT, batch_id=batch_id, container_name=container_name)
    return [
        {
            "script": BRONZE_BATCH_SCRIPT,
            "batch_id": batch_id,
            "returncode": res["returncode"],
        }
    ]


def _parse_rows_in_from_output(output: str) -> Optional[int]:
    """Đọc giá trị rows_in từ stdout của gatekeeper.py (JSON hoặc dòng ROWS_IN=...)."""
    for line in reversed(output.splitlines()):
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.startswith("{") and stripped.endswith("}"):
            try:
                data = json.loads(stripped)
                if "rows_in" in data and data["rows_in"] is not None:
                    return int(data["rows_in"])
            except (ValueError, TypeError):
                pass

        match = re.search(r"(?:ROWS_IN|rows_in)\s*[:=]\s*([0-9,]+)", stripped)
        if match:
            return int(match.group(1).replace(",", ""))
    return None


def run_gatekeeper(
    batch_id: str,
    container_name: str = SPARK_CONTAINER_NAME,
) -> int:
    """Chạy gatekeeper.py đối soát Bronze vs Raw và trả về tổng rows_in của batch."""
    res = run_spark_script(GATEKEEPER_SCRIPT, batch_id=batch_id, container_name=container_name)
    combined_out = f"{res.get('stdout', '')}\n{res.get('stderr', '')}"
    rows_in = _parse_rows_in_from_output(combined_out)
    if rows_in is None:
        raise RuntimeError(
            f"[GATEKEEPER] Không đọc được giá trị rows_in từ đầu ra của {GATEKEEPER_SCRIPT} "
            f"(batch={batch_id}). Cần in 'ROWS_IN=<số>' hoặc JSON chứa khóa 'rows_in'."
        )
    return rows_in
