"""
streamlit/display_rules.py - Quy tắc hiển thị KPI, ghi chú, cờ mẫu nhỏ và giá trị rỗng (B-603)
Tác giả phụ trách: Minh | Reviewer: Kiên
Tham chiếu:
- Design Serving: Mục III (Quy tắc hiển thị: Ghi chú giới hạn, Cờ mẫu nhỏ, Không xếp hạng, Giá trị rỗng)
- Design Build: B-603 (đọc B-602: streamlit/kpi_notes.csv)
- Requirement v3: F15, Mẫu nhỏ
"""

from __future__ import annotations

import csv
import os
from typing import Any, Dict, Iterable, List, Optional, Sequence

import pandas as pd
import streamlit as st

NULL_LABEL = "— (không đủ dữ liệu)"
SMALL_SAMPLE_BADGE = "⚠️ Mẫu nhỏ"
SMALL_SAMPLE_CELL_CSS = "background-color: #FFF3CD; color: #7A4F01; font-weight: 600;"
MUTED_CELL_CSS = "color: #6C757D; font-style: italic;"


def _default_notes_path() -> str:
    return os.path.join(os.path.dirname(os.path.abspath(__file__)), "kpi_notes.csv")


def _default_formulas_path() -> str:
    return os.path.join(os.path.dirname(os.path.abspath(__file__)), "kpi_formulas.csv")


def load_kpi_formulas(csv_path: Optional[str] = None) -> List[Dict[str, str]]:
    """Đọc danh sách công thức tính KPI từ streamlit/kpi_formulas.csv."""
    path = csv_path or _default_formulas_path()
    if not os.path.exists(path):
        return []

    rows: List[Dict[str, str]] = []
    with open(path, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            rows.append(
                {
                    "uc": (row.get("uc") or "").strip(),
                    "kpi_name": (row.get("kpi_name") or "").strip(),
                    "column_name": (row.get("column_name") or "").strip(),
                    "meaning": (row.get("meaning") or "").strip(),
                    "formula": (row.get("formula") or "").strip(),
                    "source_table": (row.get("source_table") or "").strip(),
                    "small_sample_rule": (row.get("small_sample_rule") or "").strip(),
                }
            )
    return rows


def get_formulas_by_uc(uc_list: Iterable[str], csv_path: Optional[str] = None) -> List[Dict[str, str]]:
    """Lọc danh sách công thức tính KPI theo một hoặc nhiều mã UC."""
    wanted = {u.strip().upper() for u in uc_list}
    return [row for row in load_kpi_formulas(csv_path) if row["uc"].upper() in wanted]


def load_kpi_notes(csv_path: Optional[str] = None) -> List[Dict[str, str]]:
    """Đọc toàn bộ danh sách ghi chú giới hạn KPI từ streamlit/kpi_notes.csv."""
    path = csv_path or _default_notes_path()
    if not os.path.exists(path):
        return []

    rows: List[Dict[str, str]] = []
    with open(path, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        for row in reader:
            rows.append(
                {
                    "uc": (row.get("uc") or "").strip(),
                    "kpi_name": (row.get("kpi_name") or "").strip(),
                    "column_name": (row.get("column_name") or "").strip(),
                    "note": (row.get("note") or "").strip(),
                }
            )
    return rows


def get_kpi_note(kpi_name: str, csv_path: Optional[str] = None) -> str:
    """Tra cứu ghi chú giới hạn theo tên KPI; trả về chuỗi rỗng nếu ô Lưu ý trống."""
    target = kpi_name.strip()
    for row in load_kpi_notes(csv_path):
        if row["kpi_name"] == target:
            return row["note"]
    return ""


def get_notes_by_uc(uc_list: Iterable[str], csv_path: Optional[str] = None) -> List[Dict[str, str]]:
    """Lọc danh sách ghi chú KPI theo một hoặc nhiều mã UC (ví dụ ['UC-04'])."""
    wanted = {u.strip().upper() for u in uc_list}
    return [row for row in load_kpi_notes(csv_path) if row["uc"].upper() in wanted]


def is_missing(value: Any) -> bool:
    """Kiểm tra giá trị NULL / NaN / None."""
    if value is None:
        return True
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def format_kpi_value(
    value: Any,
    kind: str = "number",
    decimals: int = 2,
    is_small: bool = False,
) -> str:
    """
    Định dạng giá trị KPI tuân thủ Quy tắc hiển thị (Design Serving):
    - Tỷ lệ / trung bình (rate, number, currency, seconds) bị NULL -> '— (không đủ dữ liệu)', không hiển thị 0.
    - Cột đếm / tổng (count, sum) bằng 0 -> hiển thị 0.
    - Dòng có cờ mẫu nhỏ bật -> gắn nhãn cảnh báo '⚠️ Mẫu nhỏ' cạnh giá trị.
    """
    if kind in ("count", "sum"):
        if is_missing(value):
            formatted = "0" if kind == "count" else NULL_LABEL
        else:
            formatted = f"{int(round(float(value))):,}" if kind == "count" else f"{float(value):,.{decimals}f}"
    else:
        if is_missing(value):
            formatted = NULL_LABEL
        elif kind == "rate":
            formatted = f"{float(value) * 100:.{decimals}f}%"
        elif kind == "currency":
            formatted = f"{float(value):,.{decimals}f}"
        elif kind == "seconds":
            formatted = f"{float(value):,.{decimals}f}s"
        else:
            formatted = f"{float(value):,.{decimals}f}"

    if is_small:
        return f"{formatted} {SMALL_SAMPLE_BADGE}"
    return formatted


def should_flag_small_sample(row: pd.Series, column_name: str = "") -> bool:
    """
    Xác định có hiển thị nhãn mẫu nhỏ cho KPI trên một dòng hay không (Design Serving R51):
    - Mọi KPI bật nhãn khi is_small_sample = True.
    - Riêng KPI 'score_gap' (Chênh lệch điểm do giao trễ) bật nhãn cả khi is_small_gap_group = True.
    """
    base_flag = bool(row.get("is_small_sample", False)) if not is_missing(row.get("is_small_sample")) else False
    if column_name == "score_gap":
        gap_flag = bool(row.get("is_small_gap_group", False)) if not is_missing(row.get("is_small_gap_group")) else False
        return base_flag or gap_flag
    return base_flag


def format_display_dataframe(
    df: pd.DataFrame,
    slice_cols: Sequence[str],
    kpi_columns: Dict[str, Dict[str, Any]],
    inline_small_badge: bool = True,
    include_small_flag_col: bool = True,
) -> pd.DataFrame:
    """
    Tạo DataFrame hiển thị theo đúng Quy tắc hiển thị:
    - Sắp xếp cố định theo khóa lát cắt (slice_cols), KHÔNG xếp hạng theo giá trị KPI.
    - Khi inline_small_badge=True (mặc định cho đối chiếu F15): gắn nhãn '⚠️ Mẫu nhỏ' cạnh KPI.
    - Khi inline_small_badge=False (dùng kèm render_kpi_table): giữ số sạch để tô nền vàng ô mẫu nhỏ.
    - Giá trị tỷ lệ/trung bình NULL hiển thị '— (không đủ dữ liệu)'.

    kpi_columns: {
        'col_name': {'label': 'Tên hiển thị', 'kind': 'rate'|'number'|'count'|'currency'|'seconds', 'decimals': 2}
    }
    """
    if df.empty:
        return pd.DataFrame()

    sorted_df = df.sort_values(by=list(slice_cols), ascending=True).reset_index(drop=True)
    out = pd.DataFrame()

    for col in slice_cols:
        out[col] = sorted_df[col].astype(str)

    if "n_obs" in sorted_df.columns:
        out["Số quan sát (n_obs)"] = sorted_df["n_obs"].apply(
            lambda v: "0" if is_missing(v) else f"{int(v):,}"
        )

    for col_name, spec in kpi_columns.items():
        if col_name not in sorted_df.columns:
            continue
        label = spec.get("label", col_name)
        kind = spec.get("kind", "number")
        decimals = int(spec.get("decimals", 2))
        out[label] = sorted_df.apply(
            lambda r: format_kpi_value(
                r[col_name],
                kind=kind,
                decimals=decimals,
                is_small=inline_small_badge and should_flag_small_sample(r, column_name=col_name),
            ),
            axis=1,
        )

    if include_small_flag_col and "is_small_sample" in sorted_df.columns:
        out["Cảnh báo mẫu nhỏ"] = sorted_df["is_small_sample"].apply(
            lambda flag: SMALL_SAMPLE_BADGE if (not is_missing(flag) and bool(flag)) else ""
        )

    return out


def render_kpi_table(
    df: pd.DataFrame,
    slice_cols: Sequence[str],
    kpi_columns: Dict[str, Dict[str, Any]],
    no_data_mask: Optional[pd.Series] = None,
    no_data_label: str = "Not available",
    small_sample_note: Optional[str] = None,
) -> None:
    """
    Hiển thị bảng KPI sạch trên giao diện Streamlit:
    - Không chèn chuỗi '⚠️ Mẫu nhỏ' vào từng ô gây tràn chữ.
    - Tô nền vàng nổi bật các ô thuộc dòng/cột có cờ mẫu nhỏ (is_small_sample hoặc is_small_gap_group
      cho score_gap) kèm dòng chú thích ngắn gọn ngay phía trên bảng.
    - Hỗ trợ hiển thị nhãn `no_data_label` (ví dụ 'Not available') với chữ xám nghiêng cho các dòng không có dữ liệu.
    """
    if df.empty:
        return

    work_df = df.copy()
    has_no_data = no_data_mask is not None
    if has_no_data:
        work_df["__no_data_row__"] = no_data_mask.fillna(False).astype(bool).values

    sorted_df = work_df.sort_values(by=list(slice_cols), ascending=True).reset_index(drop=True)
    sorted_no_data = (
        sorted_df["__no_data_row__"].astype(bool)
        if has_no_data
        else pd.Series([False] * len(sorted_df), index=sorted_df.index)
    )

    display_df = format_display_dataframe(
        sorted_df,
        slice_cols=slice_cols,
        kpi_columns=kpi_columns,
        inline_small_badge=False,
        include_small_flag_col=False,
    )

    value_cols = [c for c in display_df.columns if c not in slice_cols]
    if sorted_no_data.any():
        display_df.loc[sorted_no_data.values, value_cols] = no_data_label

    label_to_col = {
        spec.get("label", col_name): col_name
        for col_name, spec in kpi_columns.items()
        if col_name in sorted_df.columns
    }

    has_highlighted_small = False
    style_grid = pd.DataFrame("", index=display_df.index, columns=display_df.columns)

    for idx in range(len(sorted_df)):
        if bool(sorted_no_data.iloc[idx]):
            for col_label in value_cols:
                style_grid.iat[idx, display_df.columns.get_loc(col_label)] = MUTED_CELL_CSS
            continue

        raw_row = sorted_df.iloc[idx]
        row_small = should_flag_small_sample(raw_row, column_name="")
        if row_small and "Số quan sát (n_obs)" in display_df.columns:
            style_grid.iat[idx, display_df.columns.get_loc("Số quan sát (n_obs)")] = SMALL_SAMPLE_CELL_CSS
            has_highlighted_small = True

        for col_label, src_col in label_to_col.items():
            col_pos = display_df.columns.get_loc(col_label)
            cell_val = str(display_df.iat[idx, col_pos])
            if should_flag_small_sample(raw_row, column_name=src_col):
                style_grid.iat[idx, col_pos] = SMALL_SAMPLE_CELL_CSS
                has_highlighted_small = True
            elif cell_val in (NULL_LABEL, no_data_label):
                style_grid.iat[idx, col_pos] = MUTED_CELL_CSS

    legend_parts: List[str] = []
    if has_highlighted_small:
        note_text = small_sample_note or "Ô có cờ mẫu nhỏ (cần thận trọng khi diễn giải, không xếp hạng)."
        legend_parts.append(
            "<span style='background-color:#FFF3CD; color:#7A4F01; padding:2px 8px; "
            "border-radius:4px; font-weight:600; border:1px solid #FFE69C;'>Ô nền vàng</span> "
            f"<span>{note_text}</span>"
        )
    if sorted_no_data.any():
        legend_parts.append(
            f"<span style='color:#6C757D; font-style:italic; font-weight:600;'>{no_data_label}</span> "
            "<span>Không có dữ liệu phát sinh trong kỳ.</span>"
        )
    if legend_parts:
        st.markdown(
            "<div style='font-size:0.88rem; margin:0.2rem 0 0.5rem 0; display:flex; "
            "flex-wrap:wrap; gap:14px; align-items:center;'>"
            + " ".join(f"<div>{part}</div>" for part in legend_parts)
            + "</div>",
            unsafe_allow_html=True,
        )

    styled_df = display_df.style.apply(lambda _: style_grid, axis=None)
    st.dataframe(styled_df, use_container_width=True, hide_index=True)


def render_kpi_notes_panel(uc_list: Iterable[str], title: str = "Ghi chú giới hạn các KPI") -> None:
    """
    Hiển thị ghi chú giới hạn từ Requirement v3 (cột Lưu ý) kèm giải thích cách tính KPI ngay trên dashboard.
    Theo Design Serving R50: KPI có ô Lưu ý trống thì không hiển thị ghi chú giới hạn.
    """
    notes = [item for item in get_notes_by_uc(uc_list) if item["note"]]
    formulas = get_formulas_by_uc(uc_list)
    if not notes and not formulas:
        return

    with st.expander(f"{title} & Cách tính KPI", expanded=True):
        tab_notes, tab_formulas = st.tabs(["Ghi chú dữ liệu", "Cách tính KPI"])
        with tab_notes:
            if not notes:
                st.caption("Không có ghi chú giới hạn bổ sung cho nhóm chỉ số này.")
            else:
                for item in notes:
                    st.markdown(f"- **{item['kpi_name']}**: {item['note']}")
        with tab_formulas:
            if not formulas:
                st.caption("Chưa có bảng mô tả cách tính KPI.")
            else:
                formula_df = pd.DataFrame(
                    [
                        {
                            "Tên KPI": item["kpi_name"],
                            "Ý nghĩa": item["meaning"],
                            "Cách tính": item["formula"],
                            "Quy tắc mẫu nhỏ": item["small_sample_rule"],
                            "Cột dữ liệu": item["column_name"],
                        }
                        for item in formulas
                    ]
                )
                st.dataframe(formula_df, use_container_width=True, hide_index=True)
