"""
reference/compare_dashboard.py - Đối chiếu số liệu và nhãn hiển thị của 3 trang dashboard với giá trị tham chiếu (B-704)
Tác giả phụ trách: Hoàng | Reviewer: Minh
Tham chiếu:
- Design Deployment (Mục III: Giá trị tham chiếu - Phạm vi so; Mục IV: Ma trận nghiệm thu F15)
- Design Serving (Mục III: Dashboard, Quy tắc hiển thị R49-R54, Nguồn của KPI trên dashboard R56-R65; Mục VI: R113, R127)
- Design Build v1.2 (B-704)
- Requirement v3 (F14, F15)

Kiểm tra đủ 5 nhóm tiêu chí trên cả 3 trang dashboard (kinh_doanh, marketing, hanh_vi):
1. Đường đọc & nguồn đọc (R49, R113):
   - Đọc 7 bảng KPI hiển thị trên 3 trang qua streamlit/dremio_client.load_kpi_table() (Arrow Flight SQL, không cache)
     hoặc từ --gold-csv-dir để kiểm thử ngoại tuyến.
   - Xác nhận trang Hành vi chỉ đọc kpi_funnel_day (không đọc kpi_funnel_month),
     và mã nguồn 3 trang không truy vấn trực tiếp Silver/Bronze/Raw/fact/dim.
2. Đối chiếu số liệu theo khóa lát cắt (Design Deployment R103, So khớp với Spark):
   - Bộ lọc cố định mỗi trang (mặc định toàn bộ; hỗ trợ --month-start/--month-end và --date-start/--date-end).
   - Ngoại lệ R127: kpi_lead_origin luôn so toàn kỳ, KHÔNG chịu bộ lọc khoảng tháng.
   - Số đếm/tổng khớp chính xác; tỷ lệ và trung bình làm tròn 4 chữ số thập phân trước khi so với reference/reference_values.csv.
3. Đối chiếu định dạng & nhãn hiển thị qua streamlit/display_rules.format_display_dataframe() (B-603):
   - R53 (Giá trị rỗng): tỷ lệ/trung bình NULL phải hiển thị nhãn '— (không đủ dữ liệu)', không hiển thị 0;
     cột đếm/tổng bằng 0 phải hiển thị 0 (không hiển thị nhãn không đủ dữ liệu).
   - R51 (Cờ mẫu nhỏ): dòng có is_small_sample=true phải gắn '⚠️ Mẫu nhỏ' ở mọi KPI của dòng;
     riêng score_gap phải gắn nhãn cả khi is_small_gap_group=true; dòng cờ false không gắn nhãn.
   - R52 (Không xếp hạng): thứ tự dòng hiển thị phải sắp tăng dần theo khóa lát cắt.
4. Ghi chú giới hạn KPI (R50):
   - Đối chiếu streamlit/kpi_notes.csv qua display_rules.get_notes_by_uc() cho UC-01..UC-04,
     ô Lưu ý trống không hiển thị ghi chú, và Thời gian chốt trung bình không chứa 'đọc kèm trung vị'.
5. Xuất báo cáo Bảng so khớp tùy chọn (--output) làm bằng chứng nghiệm thu F15.
"""

from __future__ import annotations

import argparse
import ast
import csv
import os
import re
import sys
from typing import Any, Dict, List, Optional, Sequence, Tuple

import pandas as pd

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(CURRENT_DIR)
STREAMLIT_DIR = os.path.join(PROJECT_ROOT, "streamlit")

for p in (PROJECT_ROOT, STREAMLIT_DIR):
    if p not in sys.path:
        sys.path.insert(0, p)

from reference.reference_common import compare_keyed_maps, load_reference_csv
import display_rules

# 7 bảng KPI hiển thị trên 3 trang theo Design Serving R58-R65 & R113
# (kpi_funnel_month không hiển thị trên trang Hành vi theo R113)
DASHBOARD_PAGE_SPECS: Dict[str, Dict[str, Any]] = {
    "kinh_doanh": {
        "page_file": os.path.join(STREAMLIT_DIR, "pages", "kinh_doanh.py"),
        "ucs": ["UC-01", "UC-02"],
        "filter_kind": "month",
        "tables": [
            {
                "table_name": "kpi_sales_month",
                "slice_cols": ["year_month"],
                "filter_col": "year_month",
                "kpi_columns": {
                    "sum_revenue": {"label": "Doanh thu đặt mua", "kind": "sum", "decimals": 2},
                    "n_valid_orders": {"label": "Số đơn hợp lệ", "kind": "count"},
                    "order_growth": {"label": "Tăng trưởng đơn", "kind": "rate", "decimals": 2},
                    "avg_order_value": {"label": "Giá trị trung bình đơn", "kind": "currency", "decimals": 2},
                    "cancel_rate": {"label": "Tỷ lệ hủy", "kind": "rate", "decimals": 2},
                },
            },
            {
                "table_name": "kpi_sales_state_month",
                "slice_cols": ["customer_state", "year_month"],
                "filter_col": "year_month",
                "kpi_columns": {
                    "sum_revenue": {"label": "Doanh thu đặt mua", "kind": "sum", "decimals": 2},
                    "n_valid_orders": {"label": "Số đơn hợp lệ", "kind": "count"},
                    "avg_order_value": {"label": "Giá trị trung bình đơn", "kind": "currency", "decimals": 2},
                    "cancel_rate": {"label": "Tỷ lệ hủy", "kind": "rate", "decimals": 2},
                },
            },
            {
                "table_name": "kpi_delivery_month",
                "slice_cols": ["year_month"],
                "filter_col": "year_month",
                "kpi_columns": {
                    "avg_delivery_days": {"label": "Thời gian giao trung bình", "kind": "number", "decimals": 2},
                    "late_rate": {"label": "Tỷ lệ giao trễ", "kind": "rate", "decimals": 2},
                    "avg_score": {"label": "Điểm đánh giá trung bình", "kind": "number", "decimals": 2},
                    "avg_shipping_days": {"label": "Thời gian vận chuyển", "kind": "number", "decimals": 2},
                    "score_gap": {"label": "Chênh lệch điểm do giao trễ", "kind": "number", "decimals": 2},
                    "n_scored_on_time": {"label": "Số đơn đánh giá đúng hạn", "kind": "count"},
                    "n_scored_late": {"label": "Số đơn đánh giá giao trễ", "kind": "count"},
                    "n_overdue_undelivered": {"label": "Đơn quá hạn chưa giao", "kind": "count"},
                },
            },
            {
                "table_name": "kpi_delivery_state_month",
                "slice_cols": ["customer_state", "year_month"],
                "filter_col": "year_month",
                "kpi_columns": {
                    "avg_delivery_days": {"label": "Thời gian giao trung bình", "kind": "number", "decimals": 2},
                    "late_rate": {"label": "Tỷ lệ giao trễ", "kind": "rate", "decimals": 2},
                    "avg_score": {"label": "Điểm đánh giá trung bình", "kind": "number", "decimals": 2},
                    "avg_shipping_days": {"label": "Thời gian vận chuyển", "kind": "number", "decimals": 2},
                    "score_gap": {"label": "Chênh lệch điểm do giao trễ", "kind": "number", "decimals": 2},
                    "n_scored_on_time": {"label": "Số đơn đánh giá đúng hạn", "kind": "count"},
                    "n_scored_late": {"label": "Số đơn đánh giá giao trễ", "kind": "count"},
                    "n_overdue_undelivered": {"label": "Đơn quá hạn chưa giao", "kind": "count"},
                },
            },
        ],
    },
    "marketing": {
        "page_file": os.path.join(STREAMLIT_DIR, "pages", "marketing.py"),
        "ucs": ["UC-03"],
        "filter_kind": "month",
        "tables": [
            {
                "table_name": "kpi_lead_month",
                "slice_cols": ["year_month"],
                "filter_col": "year_month",
                "kpi_columns": {
                    "n_leads": {"label": "Số lead", "kind": "count"},
                    "n_leads_with_deal": {"label": "Số lead chốt deal", "kind": "count"},
                    "lead_to_deal_rate": {"label": "Tỷ lệ lead → deal", "kind": "rate", "decimals": 2},
                    "avg_days_to_close": {"label": "Thời gian chốt TB (ngày)", "kind": "number", "decimals": 2},
                    "won_30d_rate": {"label": "Tỷ lệ chốt trong 30 ngày", "kind": "rate", "decimals": 2},
                },
            },
            {
                # Design Serving R54 & R127: Phần so sánh theo nguồn lead KHÔNG chịu bộ lọc tháng (hiển thị toàn kỳ)
                "table_name": "kpi_lead_origin",
                "slice_cols": ["origin"],
                "filter_col": None,
                "kpi_columns": {
                    "n_leads": {"label": "Số lead", "kind": "count"},
                    "n_leads_with_deal": {"label": "Số lead chốt deal", "kind": "count"},
                    "lead_to_deal_rate": {"label": "Tỷ lệ lead → deal", "kind": "rate", "decimals": 2},
                    "avg_days_to_close": {"label": "Thời gian chốt TB (ngày)", "kind": "number", "decimals": 2},
                    "won_30d_rate": {"label": "Tỷ lệ chốt trong 30 ngày", "kind": "rate", "decimals": 2},
                },
            },
        ],
    },
    "hanh_vi": {
        "page_file": os.path.join(STREAMLIT_DIR, "pages", "hanh_vi.py"),
        "ucs": ["UC-04"],
        "filter_kind": "date",
        "tables": [
            {
                # Design Serving R113: Trang Hành vi chỉ dùng kpi_funnel_day, không dùng kpi_funnel_month
                "table_name": "kpi_funnel_day",
                "slice_cols": ["session_date"],
                "filter_col": "session_date",
                "kpi_columns": {
                    "n_sessions": {"label": "Số phiên", "kind": "count"},
                    "n_reach_home": {"label": "Đạt Trang chủ", "kind": "count"},
                    "n_reach_view": {"label": "Đạt Xem SP", "kind": "count"},
                    "n_reach_cart": {"label": "Đạt Thêm giỏ", "kind": "count"},
                    "n_reach_purchase": {"label": "Đạt Mua", "kind": "count"},
                    "conversion_rate": {"label": "Tỷ lệ chuyển đổi phiên", "kind": "rate", "decimals": 2},
                    "abandon_rate": {"label": "Tỷ lệ bỏ giỏ", "kind": "rate", "decimals": 2},
                    "avg_duration_seconds": {"label": "Thời lượng phiên TB", "kind": "seconds", "decimals": 2},
                    "step_rate_home_view": {"label": "Bước: Home → View", "kind": "rate", "decimals": 2},
                    "step_rate_view_cart": {"label": "Bước: View → Cart", "kind": "rate", "decimals": 2},
                    "step_rate_cart_purchase": {"label": "Bước: Cart → Purchase", "kind": "rate", "decimals": 2},
                },
            },
        ],
    },
}

FLOAT_METRIC_PREFIXES = ("avg_", "sum_revenue", "order_growth", "score_gap", "step_rate_")
FLOAT_METRIC_SUFFIXES = ("_rate",)

FORBIDDEN_SQL_PATTERNS = [
    re.compile(r"\b(silver|bronze|raw)\.[a-z0-9_]+\b", re.IGNORECASE),
    re.compile(r"\b(fact_|dim_)[a-z0-9_]+\b", re.IGNORECASE),
]


def _is_float_metric(key: Tuple[str, ...]) -> bool:
    kpi_name = key[2]
    return kpi_name.startswith(FLOAT_METRIC_PREFIXES) or kpi_name.endswith(FLOAT_METRIC_SUFFIXES)


def _to_bool(val: Any) -> bool:
    if display_rules.is_missing(val):
        return False
    if isinstance(val, bool):
        return val
    s = str(val).strip().lower()
    if s in ("true", "1", "yes"):
        return True
    if s in ("false", "0", "no", ""):
        return False
    return bool(val)


def _normalize_dataframe(df: pd.DataFrame, slice_cols: Sequence[str]) -> pd.DataFrame:
    """Chuẩn hóa cột khóa lát cắt và cột cờ boolean để đồng bộ giữa Arrow Flight và CSV ngoại tuyến."""
    out = df.copy()
    for col in slice_cols:
        if col not in out.columns:
            continue
        if col == "session_date":
            out[col] = pd.to_datetime(out[col]).dt.strftime("%Y-%m-%d")
        else:
            out[col] = out[col].astype(str).str.strip()

    for flag_col in ("is_small_sample", "is_small_gap_group"):
        if flag_col in out.columns:
            out[flag_col] = out[flag_col].apply(_to_bool)

    return out


def _load_table_df(table_name: str, slice_cols: Sequence[str], gold_csv_dir: Optional[str]) -> pd.DataFrame:
    if gold_csv_dir:
        path = os.path.join(gold_csv_dir, f"{table_name}.csv")
        if not os.path.isfile(path):
            raise FileNotFoundError(f"Không tìm thấy tệp Gold CSV: {path}")
        df = pd.read_csv(path, dtype={c: str for c in slice_cols})
    else:
        import dremio_client  # Lazy import để chế độ --gold-csv-dir không bắt buộc pyarrow

        df = dremio_client.load_kpi_table(table_name, order_by=list(slice_cols))

    return _normalize_dataframe(df, slice_cols)


def _apply_time_filter(
    df: pd.DataFrame,
    filter_col: Optional[str],
    filter_kind: str,
    month_start: Optional[str],
    month_end: Optional[str],
    date_start: Optional[str],
    date_end: Optional[str],
) -> pd.DataFrame:
    """Áp dụng bộ lọc thời gian cố định cho trang; kpi_lead_origin có filter_col=None nên luôn giữ toàn kỳ."""
    if df.empty or not filter_col or filter_col not in df.columns:
        return df.copy()

    filtered = df.copy()
    if filter_kind == "month":
        if month_start:
            filtered = filtered[filtered[filter_col] >= month_start]
        if month_end:
            filtered = filtered[filtered[filter_col] <= month_end]
    elif filter_kind == "date":
        if date_start:
            filtered = filtered[filtered[filter_col] >= date_start]
        if date_end:
            filtered = filtered[filtered[filter_col] <= date_end]

    return filtered.reset_index(drop=True)


def _df_to_metric_map(
    df: pd.DataFrame,
    table_name: str,
    slice_cols: Sequence[str],
    kpi_cols: Sequence[str],
) -> Dict[Tuple[str, str, str], Any]:
    out: Dict[Tuple[str, str, str], Any] = {}
    for _, row in df.iterrows():
        slice_key = "|".join(str(row[c]) for c in slice_cols)
        for col in kpi_cols:
            if col not in df.columns:
                continue
            val = row[col]
            out[(table_name, slice_key, col)] = None if display_rules.is_missing(val) else val
    return out


def _verify_display_rules_for_table(
    raw_df: pd.DataFrame,
    table_name: str,
    slice_cols: Sequence[str],
    kpi_columns: Dict[str, Dict[str, Any]],
    expected_ref: Dict[Tuple[str, str, str], Optional[str]],
) -> Tuple[List[str], int, int]:
    """
    Kiểm tra Quy tắc hiển thị (Design Serving R51-R53) trên kết quả format_display_dataframe():
    - R52: Thứ tự dòng tăng dần theo slice_cols (không xếp hạng).
    - R53: Tỷ lệ/trung bình NULL -> nhãn '— (không đủ dữ liệu)'; đếm/tổng bằng 0 -> '0'.
    - R51: Cờ mẫu nhỏ (is_small_sample & is_small_gap_group cho score_gap).
    Trả về (diffs, null_labels_checked, small_sample_checked).
    """
    diffs: List[str] = []
    null_checked = 0
    small_checked = 0

    if raw_df.empty:
        return diffs, null_checked, small_checked

    sorted_raw = raw_df.sort_values(by=list(slice_cols), ascending=True).reset_index(drop=True)
    display_df = display_rules.format_display_dataframe(
        raw_df,
        slice_cols=slice_cols,
        kpi_columns=kpi_columns,
    )

    if len(display_df) != len(sorted_raw):
        diffs.append(
            f"[{table_name}] Số dòng sau format_display_dataframe lệch: "
            f"gốc={len(sorted_raw)}, hiển thị={len(display_df)}"
        )
        return diffs, null_checked, small_checked

    # R52: Không xếp hạng — kiểm tra thứ tự khóa lát cắt khớp tuyệt đối bản sắp tăng dần
    actual_keys = [tuple(str(display_df.iloc[i][c]) for c in slice_cols) for i in range(len(display_df))]
    expected_keys = [tuple(str(sorted_raw.iloc[i][c]) for c in slice_cols) for i in range(len(sorted_raw))]
    if actual_keys != expected_keys:
        diffs.append(f"[{table_name}] Thứ tự dòng hiển thị không khớp thứ tự khóa lát cắt {list(slice_cols)} (vi phạm R52).")

    for i in range(len(sorted_raw)):
        raw_row = sorted_raw.iloc[i]
        disp_row = display_df.iloc[i]
        slice_key = "|".join(str(raw_row[c]) for c in slice_cols)

        for col_name, spec in kpi_columns.items():
            label = spec.get("label", col_name)
            kind = spec.get("kind", "number")
            if label not in display_df.columns:
                diffs.append(f"[{table_name}] Thiếu cột hiển thị '{label}' (từ cột Gold '{col_name}').")
                continue

            rendered = str(disp_row[label])
            ref_val = expected_ref.get((table_name, slice_key, col_name))
            is_ref_null = ref_val is None or ref_val == ""

            # R53: Kiểm tra nhãn 'không đủ dữ liệu' cho tỷ lệ/trung bình NULL và '0' cho cột đếm/tổng
            if kind in ("rate", "number", "currency", "seconds"):
                if is_ref_null:
                    null_checked += 1
                    if display_rules.NULL_LABEL not in rendered:
                        diffs.append(
                            f"[{table_name}] ({slice_key}, {col_name}): giá trị tham chiếu NULL "
                            f"nhưng hiển thị '{rendered}' (thiếu nhãn '{display_rules.NULL_LABEL}')."
                        )
                else:
                    if display_rules.NULL_LABEL in rendered:
                        diffs.append(
                            f"[{table_name}] ({slice_key}, {col_name}): giá trị tham chiếu={ref_val} "
                            f"nhưng hiển thị nhãn NULL '{rendered}'."
                        )
            elif kind in ("count", "sum"):
                if not is_ref_null and float(ref_val) == 0.0:
                    null_checked += 1
                    if display_rules.NULL_LABEL in rendered:
                        diffs.append(
                            f"[{table_name}] ({slice_key}, {col_name}): cột đếm/tổng bằng 0 "
                            f"nhưng lại hiển thị '{rendered}' (theo R53 phải hiển thị 0)."
                        )

            # R51: Kiểm tra nhãn cờ mẫu nhỏ (is_small_sample và is_small_gap_group cho score_gap)
            expect_small = display_rules.should_flag_small_sample(raw_row, column_name=col_name)
            has_badge = display_rules.SMALL_SAMPLE_BADGE in rendered
            small_checked += 1
            if expect_small and not has_badge:
                diffs.append(
                    f"[{table_name}] ({slice_key}, {col_name}): cờ mẫu nhỏ bật nhưng hiển thị '{rendered}' "
                    f"không có nhãn '{display_rules.SMALL_SAMPLE_BADGE}'."
                )
            elif not expect_small and has_badge:
                diffs.append(
                    f"[{table_name}] ({slice_key}, {col_name}): cờ mẫu nhỏ tắt nhưng vẫn gắn nhãn "
                    f"'{display_rules.SMALL_SAMPLE_BADGE}' trong '{rendered}'."
                )

    return diffs, null_checked, small_checked


def _verify_kpi_notes(ucs: Sequence[str]) -> List[str]:
    """Kiểm tra Quy tắc Ghi chú giới hạn (Design Serving R50) trên streamlit/kpi_notes.csv."""
    diffs: List[str] = []
    notes = display_rules.get_notes_by_uc(ucs)
    if not notes:
        diffs.append(f"Không đọc được ghi chú KPI nào cho {list(ucs)} từ streamlit/kpi_notes.csv.")
        return diffs

    by_col = {n["column_name"]: n for n in notes}

    # R50: Các KPI có ô Lưu ý trống không hiển thị ghi chú
    for empty_col in ("avg_order_value", "abandon_rate"):
        if empty_col in by_col and by_col[empty_col]["note"] != "":
            diffs.append(
                f"Vi phạm R50: KPI '{empty_col}' phải có ghi chú rỗng, nhưng đang có '{by_col[empty_col]['note']}'."
            )

    # R50 ngoại lệ UC-03: Thời gian chốt trung bình không hiển thị vế 'đọc kèm trung vị'
    if "avg_days_to_close" in by_col:
        note_text = by_col["avg_days_to_close"]["note"]
        if not note_text:
            diffs.append("Thiếu ghi chú giới hạn cho KPI 'avg_days_to_close' (UC-03).")
        elif "trung vị" in note_text.lower():
            diffs.append(
                "Vi phạm R50: ghi chú 'avg_days_to_close' không được chứa vế 'đọc kèm trung vị'."
            )

    return diffs


def _verify_page_source_file(page_name: str, spec: Dict[str, Any]) -> List[str]:
    """Kiểm tra tệp trang Streamlit tồn tại, hợp lệ cú pháp và tuân thủ R49 (nguồn đọc) + R113 qua AST."""
    diffs: List[str] = []
    page_file = spec["page_file"]
    if not os.path.isfile(page_file) or os.path.getsize(page_file) == 0:
        diffs.append(f"Trang '{page_name}' thiếu mã nguồn hoặc đang rỗng: {page_file}")
        return diffs

    with open(page_file, mode="r", encoding="utf-8") as f:
        content = f.read()

    try:
        tree = ast.parse(content, filename=page_file)
    except SyntaxError as exc:
        diffs.append(f"Trang '{page_name}' lỗi cú pháp Python tại dòng {exc.lineno}: {exc.msg}")
        return diffs

    loaded_tables: List[str] = []
    expected_tables = {t["table_name"] for t in spec["tables"]}

    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func_name = ""
        if isinstance(node.func, ast.Attribute):
            func_name = node.func.attr
        elif isinstance(node.func, ast.Name):
            func_name = node.func.id

        if func_name == "load_kpi_table" and node.args and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str):
            tbl = node.args[0].value.strip()
            loaded_tables.append(tbl)
            if tbl not in expected_tables:
                diffs.append(
                    f"Trang '{page_name}' gọi load_kpi_table('{tbl}') ngoài danh sách cho phép {sorted(expected_tables)} (R49/R113)."
                )

        if func_name == "query_sql" and node.args and isinstance(node.args[0], ast.Constant) and isinstance(node.args[0].value, str):
            sql_text = node.args[0].value
            for pat in FORBIDDEN_SQL_PATTERNS:
                m = pat.search(sql_text)
                if m:
                    diffs.append(
                        f"Trang '{page_name}' truy vấn trực tiếp '{m.group(0)}' trong query_sql — vi phạm R49."
                    )

    for tname in sorted(expected_tables):
        if tname not in loaded_tables:
            diffs.append(f"Trang '{page_name}' chưa gọi load_kpi_table('{tname}') theo Design Serving R58-R65.")

    return diffs


def _write_report_csv(report_rows: Sequence[Dict[str, Any]], output_path: str) -> None:
    os.makedirs(os.path.dirname(os.path.abspath(output_path)), exist_ok=True)
    fieldnames = [
        "page",
        "table_name",
        "rows_checked",
        "metrics_checked",
        "null_labels_checked",
        "small_sample_checked",
        "diff_count",
        "status",
    ]
    with open(output_path, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for row in report_rows:
            writer.writerow(row)


def main() -> None:
    parser = argparse.ArgumentParser(
        description="So khớp số liệu và nhãn hiển thị 3 trang dashboard với reference/reference_values.csv (B-704)."
    )
    parser.add_argument(
        "--reference-csv",
        default=os.path.join(PROJECT_ROOT, "reference", "reference_values.csv"),
        help="Đường dẫn tệp giá trị tham chiếu (B-436).",
    )
    parser.add_argument(
        "--gold-csv-dir",
        default=None,
        help="Nếu cung cấp, đọc các bảng KPI Gold từ thư mục CSV thay vì Arrow Flight SQL (dùng kiểm thử ngoại tuyến).",
    )
    parser.add_argument(
        "--pages",
        nargs="+",
        choices=list(DASHBOARD_PAGE_SPECS.keys()),
        default=list(DASHBOARD_PAGE_SPECS.keys()),
        help="Danh sách trang cần kiểm tra (mặc định: cả 3 trang kinh_doanh, marketing, hanh_vi).",
    )
    parser.add_argument(
        "--month-start",
        default=None,
        help="Tháng bắt đầu bộ lọc cố định (YYYY-MM) cho trang Kinh doanh và xu hướng Marketing. Mặc định: toàn bộ.",
    )
    parser.add_argument(
        "--month-end",
        default=None,
        help="Tháng kết thúc bộ lọc cố định (YYYY-MM) cho trang Kinh doanh và xu hướng Marketing. Mặc định: toàn bộ.",
    )
    parser.add_argument(
        "--date-start",
        default=None,
        help="Ngày bắt đầu bộ lọc cố định (YYYY-MM-DD) cho trang Hành vi. Mặc định: toàn bộ.",
    )
    parser.add_argument(
        "--date-end",
        default=None,
        help="Ngày kết thúc bộ lọc cố định (YYYY-MM-DD) cho trang Hành vi. Mặc định: toàn bộ.",
    )
    parser.add_argument(
        "--skip-page-file-check",
        action="store_true",
        help="Bỏ qua kiểm tra tệp mã nguồn streamlit/pages/*.py (hữu ích khi kiểm thử dữ liệu trước khi trang hoàn tất).",
    )
    parser.add_argument(
        "--output",
        default=None,
        help="Đường dẫn tệp CSV xuất Bảng so khớp dashboard (bằng chứng nghiệm thu F15).",
    )
    args = parser.parse_args()

    expected_all = load_reference_csv(args.reference_csv)
    all_diffs: List[str] = []
    report_rows: List[Dict[str, Any]] = []

    print("=== ĐỐI CHIẾU DASHBOARD VỚI GIÁ TRỊ THAM CHIẾU (B-704 / F15) ===")
    for page_name in args.pages:
        spec = DASHBOARD_PAGE_SPECS[page_name]
        print(f"\n--- Trang: {page_name} (UC: {', '.join(spec['ucs'])}) ---")

        # 1. Kiểm tra mã nguồn trang & ghi chú giới hạn KPI (R49, R50, R113)
        page_diffs: List[str] = []
        if not args.skip_page_file_check:
            page_diffs.extend(_verify_page_source_file(page_name, spec))
        page_diffs.extend(_verify_kpi_notes(spec["ucs"]))
        if page_diffs:
            all_diffs.extend(page_diffs)
            for d in page_diffs:
                print(f"  [LỖI QUY TẮC] {d}", file=sys.stderr)
        else:
            print("  [OK] Quy tắc nguồn đọc (R49/R113) và ghi chú giới hạn KPI (R50) đạt.")

        # 2. Kiểm tra từng bảng KPI hiển thị trên trang
        for tbl_spec in spec["tables"]:
            tname = tbl_spec["table_name"]
            slice_cols = tbl_spec["slice_cols"]
            filter_col = tbl_spec["filter_col"]
            kpi_columns = tbl_spec["kpi_columns"]
            kpi_col_names = list(kpi_columns.keys())

            raw_df = _load_table_df(tname, slice_cols, args.gold_csv_dir)
            filtered_df = _apply_time_filter(
                raw_df,
                filter_col=filter_col,
                filter_kind=spec["filter_kind"],
                month_start=args.month_start,
                month_end=args.month_end,
                date_start=args.date_start,
                date_end=args.date_end,
            )

            # Lọc tập giá trị tham chiếu đúng theo bảng, các cột KPI hiển thị và bộ lọc thời gian của trang
            expected_tbl: Dict[Tuple[str, str, str], Optional[str]] = {}
            for (rtbl, rslice, rkpi), rval in expected_all.items():
                if rtbl != tname or rkpi not in kpi_columns:
                    continue
                if filter_col:
                    # Lấy giá trị cột thời gian từ slice_key (vd 'SP|2018-05' -> '2018-05', '2018-05' -> '2018-05')
                    parts = rslice.split("|")
                    time_val = parts[slice_cols.index(filter_col)]
                    if spec["filter_kind"] == "month":
                        if args.month_start and time_val < args.month_start:
                            continue
                        if args.month_end and time_val > args.month_end:
                            continue
                    elif spec["filter_kind"] == "date":
                        if args.date_start and time_val < args.date_start:
                            continue
                        if args.date_end and time_val > args.date_end:
                            continue
                expected_tbl[(rtbl, rslice, rkpi)] = rval

            actual_tbl = _df_to_metric_map(filtered_df, tname, slice_cols, kpi_col_names)
            num_ok, num_diffs = compare_keyed_maps(expected_tbl, actual_tbl, float_keys=_is_float_metric)

            disp_diffs, null_checked, small_checked = _verify_display_rules_for_table(
                filtered_df,
                table_name=tname,
                slice_cols=slice_cols,
                kpi_columns=kpi_columns,
                expected_ref=expected_tbl,
            )

            tbl_diffs = num_diffs + disp_diffs
            all_diffs.extend(tbl_diffs)
            status = "PASS" if (num_ok and not disp_diffs) else "FAIL"

            report_rows.append(
                {
                    "page": page_name,
                    "table_name": tname,
                    "rows_checked": len(filtered_df),
                    "metrics_checked": len(expected_tbl),
                    "null_labels_checked": null_checked,
                    "small_sample_checked": small_checked,
                    "diff_count": len(tbl_diffs),
                    "status": status,
                }
            )
            print(
                f"  [{status:4}] {tname:26} | dòng={len(filtered_df):>5,} | "
                f"chỉ số={len(expected_tbl):>6,} | nhãn NULL/0={null_checked:>4,} | "
                f"cờ mẫu nhỏ={small_checked:>6,} | lệch={len(tbl_diffs)}"
            )

    if args.output:
        _write_report_csv(report_rows, args.output)
        print(f"\nĐã ghi Bảng so khớp dashboard vào: {args.output}")

    if not all_diffs:
        total_metrics = sum(r["metrics_checked"] for r in report_rows)
        print(
            f"\n[THÀNH CÔNG] Toàn bộ {len(report_rows)} bảng hiển thị ({total_metrics:,} chỉ số KPI, "
            f"nhãn NULL, cờ mẫu nhỏ, thứ tự không xếp hạng và ghi chú giới hạn) khớp 100% thiết kế."
        )
        sys.exit(0)

    print(f"\n[THẤT BÀI] Phát hiện {len(all_diffs):,} sai lệch:", file=sys.stderr)
    for d in all_diffs[:50]:
        print(f"  - {d}", file=sys.stderr)
    if len(all_diffs) > 50:
        print(f"  ... và {len(all_diffs) - 50} sai lệch khác.", file=sys.stderr)
    sys.exit(1)


if __name__ == "__main__":
    main()
