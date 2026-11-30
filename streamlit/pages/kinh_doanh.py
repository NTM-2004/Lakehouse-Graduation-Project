"""
streamlit/pages/kinh_doanh.py - Trang Giám đốc Kinh doanh: KPI UC-01 và UC-02 (B-606)
Tác giả phụ trách: Kiên | Reviewer: Minh
Mẫu triển khai: M-11
Tham chiếu:
- Design Serving: Mục III (Dashboard Kinh doanh, Quy tắc hiển thị, Nguồn của KPI trên dashboard, Executive Summary)
- Design Serving: Mục VI (Không cộng gộp qua tháng, Không lưu đệm, Chỉ theo bang không theo danh mục)
- Requirement v3: UC-01, UC-02, F14, F15
"""

from __future__ import annotations

import os
import sys
from typing import Dict, List, Sequence

import pandas as pd
import streamlit as st

# Đảm bảo import được các module dùng chung ở thư mục gốc streamlit/
STREAMLIT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if STREAMLIT_ROOT not in sys.path:
    sys.path.insert(0, STREAMLIT_ROOT)

import display_rules
import dremio_client
import executive_summary

st.set_page_config(
    page_title="Kinh doanh & Giao hàng (UC-01, UC-02) - Lakehouse BI",
    page_icon="💼",
    layout="wide",
)


def _render_kpi_caption(kpi_name: str) -> None:
    """Hiển thị ghi chú giới hạn ngay cạnh KPI nếu cột Lưu ý không trống (Design Serving R50)."""
    note = display_rules.get_kpi_note(kpi_name)
    if note:
        st.caption(f"**{kpi_name}**: {note}")


def _flag_true_mask(df: pd.DataFrame, col_name: str) -> pd.Series:
    """Trả về Series boolean sạch (NULL -> False) cho cột cờ mẫu nhỏ đọc từ tầng Gold."""
    if col_name not in df.columns:
        return pd.Series([False] * len(df), index=df.index)
    return df[col_name].fillna(False).astype(bool)


def _append_gap_flag_column(
    display_df: pd.DataFrame,
    source_df: pd.DataFrame,
    slice_cols: Sequence[str],
) -> pd.DataFrame:
    """
    Bổ sung cột cảnh báo cờ nhóm giao trễ (is_small_gap_group) ngay cạnh cột Cảnh báo mẫu nhỏ
    để minh bạch cho KPI Chênh lệch điểm do giao trễ (Design Serving R51).
    """
    if display_df.empty or "is_small_gap_group" not in source_df.columns:
        return display_df

    sorted_src = source_df.sort_values(by=list(slice_cols), ascending=True).reset_index(drop=True)
    out = display_df.copy()
    out["Cảnh báo nhóm giao trễ"] = _flag_true_mask(sorted_src, "is_small_gap_group").apply(
        lambda flag: display_rules.SMALL_SAMPLE_BADGE if flag else ""
    )
    return out


st.title("Dashboard Giám đốc Kinh doanh (UC-01 & UC-02)")
st.caption(
    "Đối tượng: Giám đốc Kinh doanh | Nguồn: `gold.kpi_sales_month`, `gold.kpi_sales_state_month`, "
    "`gold.kpi_delivery_month`, `gold.kpi_delivery_state_month` "
    "(truy vấn trực tiếp qua Dremio Arrow Flight SQL, không lưu đệm)"
)

# 1. Đọc trực tiếp 4 bảng KPI Gold từ Dremio (không cache, sắp cố định theo khóa lát cắt)
try:
    df_sales_month = dremio_client.load_kpi_table("kpi_sales_month", order_by=["year_month"])
    df_sales_state = dremio_client.load_kpi_table(
        "kpi_sales_state_month", order_by=["customer_state", "year_month"]
    )
    df_delivery_month = dremio_client.load_kpi_table("kpi_delivery_month", order_by=["year_month"])
    df_delivery_state = dremio_client.load_kpi_table(
        "kpi_delivery_state_month", order_by=["customer_state", "year_month"]
    )
except Exception as exc:
    st.error(f"Không thể đọc các bảng KPI UC-01/UC-02 từ Dremio: {exc}")
    st.stop()

if df_sales_month.empty and df_delivery_month.empty:
    st.warning("Các bảng KPI Kinh doanh và Giao hàng hiện chưa có dữ liệu.")
    st.stop()

# Chuẩn hóa cột khóa chuỗi và cột sum_revenue (PyArrow trả DECIMAL về object/Decimal)
for df_item in (df_sales_month, df_sales_state):
    if not df_item.empty and "sum_revenue" in df_item.columns:
        df_item["sum_revenue"] = pd.to_numeric(df_item["sum_revenue"], errors="coerce")

for df_item in (df_sales_month, df_sales_state, df_delivery_month, df_delivery_state):
    if not df_item.empty and "year_month" in df_item.columns:
        df_item["year_month"] = df_item["year_month"].astype(str)
    if not df_item.empty and "customer_state" in df_item.columns:
        df_item["customer_state"] = df_item["customer_state"].astype(str)

# 2. Bộ lọc ở Sidebar: khoảng tháng bắt buộc (mặc định toàn bộ) và lọc bang tùy chọn cho bảng theo bang
all_months: List[str] = sorted(
    set(df_sales_month["year_month"].tolist()) | set(df_delivery_month["year_month"].tolist())
)
all_states: List[str] = sorted(
    set(df_sales_state["customer_state"].tolist()) | set(df_delivery_state["customer_state"].tolist())
)

with st.sidebar:
    st.header("Bộ lọc hiển thị")
    if len(all_months) > 1:
        start_month, end_month = st.select_slider(
            "Khoảng tháng mua (year_month)",
            options=all_months,
            value=(all_months[0], all_months[-1]),
        )
    else:
        start_month = end_month = all_months[0]
        st.info(f"Tháng hiển thị: {start_month}")

    selected_states: List[str] = st.multiselect(
        "Lọc bang hiển thị (tùy chọn)",
        options=all_states,
        default=[],
        help=(
            "Để trống để hiển thị toàn bộ bang. Bộ lọc chỉ áp dụng cho 2 bảng so sánh "
            "theo bang × tháng (không cộng gộp qua tháng, không xếp hạng)."
        ),
    )

sales_m_df = df_sales_month[
    (df_sales_month["year_month"] >= start_month) & (df_sales_month["year_month"] <= end_month)
].sort_values("year_month", ascending=True).reset_index(drop=True)

delivery_m_df = df_delivery_month[
    (df_delivery_month["year_month"] >= start_month) & (df_delivery_month["year_month"] <= end_month)
].sort_values("year_month", ascending=True).reset_index(drop=True)

sales_s_df = df_sales_state[
    (df_sales_state["year_month"] >= start_month) & (df_sales_state["year_month"] <= end_month)
]
delivery_s_df = df_delivery_state[
    (df_delivery_state["year_month"] >= start_month) & (df_delivery_state["year_month"] <= end_month)
]

if selected_states:
    sales_s_df = sales_s_df[sales_s_df["customer_state"].isin(selected_states)]
    delivery_s_df = delivery_s_df[delivery_s_df["customer_state"].isin(selected_states)]

sales_s_df = sales_s_df.sort_values(["customer_state", "year_month"], ascending=True).reset_index(drop=True)
delivery_s_df = delivery_s_df.sort_values(["customer_state", "year_month"], ascending=True).reset_index(drop=True)

if sales_m_df.empty and delivery_m_df.empty:
    st.warning(f"Không có dữ liệu trong khoảng tháng {start_month} đến {end_month}.")
    st.stop()

# 3. Bảng ghi chú giới hạn KPI từ Requirement v3 (cột Lưu ý)
display_rules.render_kpi_notes_panel(
    ["UC-01", "UC-02"],
    title="Ghi chú giới hạn các KPI Kinh doanh & Giao hàng (UC-01, UC-02)",
)

# 4. Tổng quan nhanh phạm vi lọc (chỉ hiển thị thành phần cộng được & đếm cờ mẫu nhỏ, không cộng gộp tỷ lệ)
n_months = len(sales_m_df)
total_valid_orders = int(sales_m_df["n_valid_orders"].fillna(0).sum()) if not sales_m_df.empty else 0
total_revenue = float(sales_m_df["sum_revenue"].fillna(0.0).sum()) if not sales_m_df.empty else 0.0
total_overdue = (
    int(delivery_m_df["n_overdue_undelivered"].fillna(0).sum()) if not delivery_m_df.empty else 0
)

sales_small_months = sales_m_df.loc[_flag_true_mask(sales_m_df, "is_small_sample"), "year_month"].tolist()
deliv_small_months = delivery_m_df.loc[_flag_true_mask(delivery_m_df, "is_small_sample"), "year_month"].tolist()
deliv_gap_small_months = delivery_m_df.loc[
    _flag_true_mask(delivery_m_df, "is_small_gap_group"), "year_month"
].tolist()

c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Số tháng hiển thị", f"{n_months:,}")
c2.metric("Tổng đơn hợp lệ (UC-01)", f"{total_valid_orders:,}")
c3.metric("Tổng doanh thu đặt mua", f"{total_revenue:,.2f}")
c4.metric("Đơn quá hạn chưa giao", f"{total_overdue:,}")
c5.metric("Tháng mẫu nhỏ (UC-01 / UC-02)", f"{len(sales_small_months)} / {len(deliv_small_months)}")

warning_parts: List[str] = []
if sales_small_months:
    warning_parts.append(
        f"**UC-01 (`is_small_sample`)**: {len(sales_small_months)} tháng ({', '.join(sales_small_months)})"
    )
if deliv_small_months:
    warning_parts.append(
        f"**UC-02 (`is_small_sample`)**: {len(deliv_small_months)} tháng ({', '.join(deliv_small_months)})"
    )
if deliv_gap_small_months:
    warning_parts.append(
        f"**Chênh lệch điểm giao trễ (`is_small_gap_group`)**: "
        f"{len(deliv_gap_small_months)} tháng ({', '.join(deliv_gap_small_months)})"
    )
if warning_parts:
    st.warning(
        "⚠️ Cảnh báo cờ mẫu nhỏ trong khoảng tháng đang chọn (lưu ý khi đọc biểu đồ xu hướng; "
        "không xếp hạng các nhóm mang cờ): " + " | ".join(warning_parts) + "."
    )

# ===========================================================================
# PHẦN 1: UC-01 — KINH DOANH (kpi_sales_month & kpi_sales_state_month)
# ===========================================================================
st.divider()
st.header("1. Kinh doanh theo tháng & theo bang (UC-01)")

st.subheader("1.1. Xu hướng kinh doanh theo tháng (`gold.kpi_sales_month`)")
sales_chart_base = sales_m_df.set_index("year_month")

tab_rev, tab_orders, tab_cancel = st.tabs(
    [
        "Doanh thu đặt mua & Giá trị TB đơn",
        "Số đơn hợp lệ & Tăng trưởng đơn",
        "Tỷ lệ hủy",
    ]
)

with tab_rev:
    _render_kpi_caption("Doanh thu đặt mua")
    _render_kpi_caption("Giá trị trung bình đơn")
    col_r1, col_r2 = st.columns(2)
    with col_r1:
        st.markdown("**Doanh thu đặt mua theo tháng**")
        st.line_chart(
            sales_chart_base[["sum_revenue"]].rename(columns={"sum_revenue": "Doanh thu đặt mua"})
        )
    with col_r2:
        st.markdown("**Giá trị trung bình đơn theo tháng**")
        st.line_chart(
            sales_chart_base[["avg_order_value"]].rename(
                columns={"avg_order_value": "Giá trị trung bình đơn"}
            )
        )

with tab_orders:
    _render_kpi_caption("Số đơn hợp lệ")
    _render_kpi_caption("Tăng trưởng đơn")
    col_o1, col_o2 = st.columns(2)
    with col_o1:
        st.markdown("**Số đơn hợp lệ theo tháng**")
        st.bar_chart(
            sales_chart_base[["n_valid_orders"]].rename(columns={"n_valid_orders": "Số đơn hợp lệ"})
        )
    with col_o2:
        st.markdown("**Tăng trưởng đơn so với tháng liền trước**")
        st.line_chart(
            sales_chart_base[["order_growth"]].rename(columns={"order_growth": "Tăng trưởng đơn"})
        )

with tab_cancel:
    _render_kpi_caption("Tỷ lệ hủy")
    st.line_chart(
        sales_chart_base[["cancel_rate"]].rename(columns={"cancel_rate": "Tỷ lệ hủy"})
    )

st.markdown("**Bảng KPI UC-01 chi tiết theo tháng (sắp theo `year_month`, không xếp hạng)**")
sales_month_cols: Dict[str, Dict[str, object]] = {
    "n_orders_total": {"label": "Tổng số đơn", "kind": "count"},
    "n_canceled_orders": {"label": "Số đơn hủy", "kind": "count"},
    "n_valid_orders": {"label": "Số đơn hợp lệ", "kind": "count"},
    "sum_revenue": {"label": "Doanh thu đặt mua", "kind": "currency", "decimals": 2},
    "avg_order_value": {"label": "Giá trị TB đơn", "kind": "currency", "decimals": 2},
    "cancel_rate": {"label": "Tỷ lệ hủy", "kind": "rate", "decimals": 2},
    "order_growth": {"label": "Tăng trưởng đơn", "kind": "rate", "decimals": 2},
}
st.dataframe(
    display_rules.format_display_dataframe(
        sales_m_df,
        slice_cols=["year_month"],
        kpi_columns=sales_month_cols,
    ),
    use_container_width=True,
    hide_index=True,
)

st.subheader("1.2. So sánh kinh doanh theo bang × tháng (`gold.kpi_sales_state_month`)")
st.caption(
    "Hiển thị đúng từng cặp `(customer_state, year_month)` trong khoảng lọc, sắp cố định theo mã bang và tháng "
    "(không cộng gộp qua tháng, không xếp hạng theo giá trị KPI)."
)
sales_state_cols: Dict[str, Dict[str, object]] = {
    "n_orders_total": {"label": "Tổng số đơn", "kind": "count"},
    "n_canceled_orders": {"label": "Số đơn hủy", "kind": "count"},
    "n_valid_orders": {"label": "Số đơn hợp lệ", "kind": "count"},
    "sum_revenue": {"label": "Doanh thu đặt mua", "kind": "currency", "decimals": 2},
    "avg_order_value": {"label": "Giá trị TB đơn", "kind": "currency", "decimals": 2},
    "cancel_rate": {"label": "Tỷ lệ hủy", "kind": "rate", "decimals": 2},
}
if sales_s_df.empty:
    st.info("Không có dòng nào trong bảng `kpi_sales_state_month` khớp điều kiện lọc.")
else:
    st.dataframe(
        display_rules.format_display_dataframe(
            sales_s_df,
            slice_cols=["customer_state", "year_month"],
            kpi_columns=sales_state_cols,
        ),
        use_container_width=True,
        hide_index=True,
    )

# ===========================================================================
# PHẦN 2: UC-02 — GIAO HÀNG & ĐÁNH GIÁ (kpi_delivery_month & kpi_delivery_state_month)
# ===========================================================================
st.divider()
st.header("2. Giao hàng & Đánh giá theo tháng & theo bang (UC-02)")

st.subheader("2.1. Xu hướng giao hàng & đánh giá theo tháng (`gold.kpi_delivery_month`)")
deliv_chart_base = delivery_m_df.set_index("year_month")

tab_time, tab_late, tab_score, tab_gap = st.tabs(
    [
        "Thời gian giao & Vận chuyển",
        "Tỷ lệ giao trễ & Đơn quá hạn chưa giao",
        "Điểm đánh giá trung bình",
        "Chênh lệch điểm do giao trễ",
    ]
)

with tab_time:
    _render_kpi_caption("Thời gian giao trung bình")
    _render_kpi_caption("Thời gian vận chuyển")
    st.line_chart(
        deliv_chart_base[["avg_delivery_days", "avg_shipping_days"]].rename(
            columns={
                "avg_delivery_days": "Thời gian giao TB (ngày)",
                "avg_shipping_days": "Thời gian vận chuyển TB (ngày)",
            }
        )
    )

with tab_late:
    _render_kpi_caption("Tỷ lệ giao trễ")
    _render_kpi_caption("Đơn quá hạn chưa giao")
    col_l1, col_l2 = st.columns(2)
    with col_l1:
        st.markdown("**Tỷ lệ giao trễ theo tháng**")
        st.line_chart(
            deliv_chart_base[["late_rate"]].rename(columns={"late_rate": "Tỷ lệ giao trễ"})
        )
    with col_l2:
        st.markdown("**Số đơn quá hạn chưa giao theo tháng mua**")
        st.bar_chart(
            deliv_chart_base[["n_overdue_undelivered"]].rename(
                columns={"n_overdue_undelivered": "Đơn quá hạn chưa giao"}
            )
        )

with tab_score:
    _render_kpi_caption("Điểm đánh giá trung bình")
    st.line_chart(
        deliv_chart_base[["avg_score"]].rename(columns={"avg_score": "Điểm đánh giá trung bình"})
    )

with tab_gap:
    _render_kpi_caption("Chênh lệch điểm do giao trễ")
    col_g1, col_g2 = st.columns(2)
    with col_g1:
        st.markdown("**Chênh lệch điểm (Đúng hạn − Giao trễ)**")
        st.line_chart(
            deliv_chart_base[["score_gap"]].rename(columns={"score_gap": "Chênh lệch điểm do giao trễ"})
        )
    with col_g2:
        st.markdown("**Số đơn có điểm theo nhóm (Đọc kèm cho chênh lệch điểm)**")
        st.bar_chart(
            deliv_chart_base[["n_scored_on_time", "n_scored_late"]].rename(
                columns={
                    "n_scored_on_time": "Đơn đúng hạn có điểm",
                    "n_scored_late": "Đơn giao trễ có điểm",
                }
            )
        )

st.markdown("**Bảng KPI UC-02 chi tiết theo tháng (sắp theo `year_month`, không xếp hạng)**")
delivery_cols: Dict[str, Dict[str, object]] = {
    "n_delivered": {"label": "Đơn đã giao", "kind": "count"},
    "avg_delivery_days": {"label": "Thời gian giao TB (ngày)", "kind": "number", "decimals": 2},
    "late_rate": {"label": "Tỷ lệ giao trễ", "kind": "rate", "decimals": 2},
    "avg_shipping_days": {"label": "Thời gian vận chuyển TB (ngày)", "kind": "number", "decimals": 2},
    "avg_score": {"label": "Điểm đánh giá TB", "kind": "number", "decimals": 2},
    "score_gap": {"label": "Chênh lệch điểm do giao trễ", "kind": "number", "decimals": 2},
    "n_scored_on_time": {"label": "Đơn đúng hạn có điểm", "kind": "count"},
    "n_scored_late": {"label": "Đơn giao trễ có điểm", "kind": "count"},
    "n_overdue_undelivered": {"label": "Đơn quá hạn chưa giao", "kind": "count"},
}
delivery_month_display = _append_gap_flag_column(
    display_rules.format_display_dataframe(
        delivery_m_df,
        slice_cols=["year_month"],
        kpi_columns=delivery_cols,
    ),
    delivery_m_df,
    slice_cols=["year_month"],
)
st.dataframe(delivery_month_display, use_container_width=True, hide_index=True)

st.subheader("2.2. So sánh giao hàng & đánh giá theo bang × tháng (`gold.kpi_delivery_state_month`)")
st.caption(
    "Hiển thị đúng từng cặp `(customer_state, year_month)` trong khoảng lọc, sắp cố định theo mã bang và tháng "
    "(không cộng gộp qua tháng, không xếp hạng; `Chênh lệch điểm do giao trễ` luôn kèm số đơn có điểm của 2 nhóm)."
)
if delivery_s_df.empty:
    st.info("Không có dòng nào trong bảng `kpi_delivery_state_month` khớp điều kiện lọc.")
else:
    delivery_state_display = _append_gap_flag_column(
        display_rules.format_display_dataframe(
            delivery_s_df,
            slice_cols=["customer_state", "year_month"],
            kpi_columns=delivery_cols,
        ),
        delivery_s_df,
        slice_cols=["customer_state", "year_month"],
    )
    st.dataframe(delivery_state_display, use_container_width=True, hide_index=True)

# ===========================================================================
# PHẦN 3: EXECUTIVE SUMMARY (AI — GOOGLE GEMINI)
# ===========================================================================
state_filter_label = (
    f"các bang: {', '.join(selected_states)}" if selected_states else "toàn bộ bang"
)
filter_desc = (
    f"Khoảng tháng từ {start_month} đến {end_month} ({n_months} tháng); "
    f"phạm vi bảng theo bang: {state_filter_label}"
)
executive_summary.render_executive_summary_section(
    page_key="kinh_doanh",
    page_title="Giám đốc Kinh doanh (UC-01 & UC-02)",
    filter_description=filter_desc,
    kpi_tables={
        "kpi_sales_month": sales_m_df,
        "kpi_sales_state_month": sales_s_df,
        "kpi_delivery_month": delivery_m_df,
        "kpi_delivery_state_month": delivery_s_df,
    },
    uc_list=["UC-01", "UC-02"],
)
