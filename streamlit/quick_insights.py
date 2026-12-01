"""
streamlit/quick_insights.py - Sinh khối "Nhận định nhanh" từ các bảng KPI đang hiển thị
Tác giả phụ trách: Minh | Reviewer: Hoàng
Tham chiếu:
- Design Serving: Mục III (Quy tắc hiển thị: Cờ mẫu nhỏ, Không xếp hạng nhóm mẫu nhỏ, Giá trị rỗng)
- Requirement v3: UC-01, UC-02, UC-03, UC-04, F15

Quy tắc bắt buộc:
- Chỉ tính toán trên các bảng KPI đang hiển thị trong phạm vi bộ lọc.
- Không viết cứng ngưỡng mẫu nhỏ trong mã UI: chỉ đọc cột cờ boolean
  `is_small_sample` (và `is_small_gap_group` cho `score_gap`) từ tầng Gold.
- Không xếp hạng hay lấy cực trị từ các dòng có cờ mẫu nhỏ.
"""

from __future__ import annotations

from typing import Dict, List, Optional, Tuple

import pandas as pd
import streamlit as st


def _sufficient_sample_df(df: Optional[pd.DataFrame], require_gap_ok: bool = False) -> pd.DataFrame:
    """Lọc giữ lại các dòng đủ mẫu theo cột cờ boolean từ tầng Gold."""
    if df is None or df.empty:
        return pd.DataFrame()
    work = df.copy()
    if "is_small_sample" in work.columns:
        small_mask = work["is_small_sample"].fillna(False).astype(bool)
        work = work[~small_mask]
    if require_gap_ok and "is_small_gap_group" in work.columns:
        gap_mask = work["is_small_gap_group"].fillna(False).astype(bool)
        work = work[~gap_mask]
    return work.reset_index(drop=True)


def _pick_extreme(
    df: pd.DataFrame,
    value_col: str,
    label_cols: List[str],
    pick_max: bool = True,
) -> Optional[Tuple[str, float]]:
    """Tìm dòng đạt giá trị cao nhất hoặc thấp nhất (bỏ qua NULL) trong tập dòng đủ mẫu."""
    if df.empty or value_col not in df.columns:
        return None
    series = pd.to_numeric(df[value_col], errors="coerce")
    valid = df[series.notna()].copy()
    if valid.empty:
        return None
    valid["_metric_val_"] = pd.to_numeric(valid[value_col], errors="coerce")
    idx = valid["_metric_val_"].idxmax() if pick_max else valid["_metric_val_"].idxmin()
    row = valid.loc[idx]
    label = " - ".join(str(row[c]) for c in label_cols if c in valid.columns)
    return label, float(row["_metric_val_"])


def _insights_kinh_doanh(kpi_tables: Dict[str, pd.DataFrame]) -> List[str]:
    insights: List[str] = []
    sales_m = kpi_tables.get("kpi_sales_month")
    sales_s = kpi_tables.get("kpi_sales_state_month")
    deliv_m = kpi_tables.get("kpi_delivery_month")
    deliv_s = kpi_tables.get("kpi_delivery_state_month")

    # 1. Kinh doanh theo tháng (UC-01)
    if sales_m is not None and not sales_m.empty:
        ok_sales = _sufficient_sample_df(sales_m)
        if ok_sales.empty:
            insights.append(
                "**Kinh doanh theo tháng**: Các tháng trong khoảng chọn đều có cờ mẫu nhỏ nên không so sánh thứ hạng."
            )
        else:
            top_rev = _pick_extreme(ok_sales, "sum_revenue", ["year_month"], pick_max=True)
            low_rev = _pick_extreme(ok_sales, "sum_revenue", ["year_month"], pick_max=False)
            if top_rev and low_rev and top_rev[0] != low_rev[0]:
                insights.append(
                    f"**Doanh thu đặt mua**: cao nhất tháng **{top_rev[0]}** ({top_rev[1]:,.2f}), "
                    f"thấp nhất tháng **{low_rev[0]}** ({low_rev[1]:,.2f})."
                )
            elif top_rev:
                insights.append(f"**Doanh thu đặt mua**: tháng **{top_rev[0]}** đạt {top_rev[1]:,.2f}.")

            top_growth = _pick_extreme(ok_sales, "order_growth", ["year_month"], pick_max=True)
            low_growth = _pick_extreme(ok_sales, "order_growth", ["year_month"], pick_max=False)
            if top_growth and low_growth and top_growth[0] != low_growth[0]:
                insights.append(
                    f"**Tăng trưởng đơn**: tăng mạnh nhất tháng **{top_growth[0]}** ({top_growth[1] * 100:+.2f}%), "
                    f"giảm mạnh nhất tháng **{low_growth[0]}** ({low_growth[1] * 100:+.2f}%)."
                )

            top_cancel = _pick_extreme(ok_sales, "cancel_rate", ["year_month"], pick_max=True)
            if top_cancel:
                insights.append(
                    f"**Tỷ lệ hủy đơn**: cao nhất tháng **{top_cancel[0]}** ({top_cancel[1] * 100:.2f}%)."
                )

    # 2. Giao hàng và đánh giá theo tháng (UC-02)
    if deliv_m is not None and not deliv_m.empty:
        total_overdue = int(pd.to_numeric(deliv_m.get("n_overdue_undelivered"), errors="coerce").fillna(0).sum())
        ok_deliv = _sufficient_sample_df(deliv_m)
        if not ok_deliv.empty:
            top_late = _pick_extreme(ok_deliv, "late_rate", ["year_month"], pick_max=True)
            low_late = _pick_extreme(ok_deliv, "late_rate", ["year_month"], pick_max=False)
            if top_late and low_late and top_late[0] != low_late[0]:
                insights.append(
                    f"**Giao hàng trễ**: cao nhất tháng **{top_late[0]}** ({top_late[1] * 100:.2f}%), "
                    f"thấp nhất tháng **{low_late[0]}** ({low_late[1] * 100:.2f}%). "
                    f"Ngoài ra có **{total_overdue:,}** đơn quá hạn chưa giao trong khoảng chọn."
                )
            elif top_late:
                insights.append(
                    f"**Giao hàng trễ**: tháng **{top_late[0]}** ở mức {top_late[1] * 100:.2f}%, "
                    f"kèm **{total_overdue:,}** đơn quá hạn chưa giao."
                )

        ok_gap = _sufficient_sample_df(deliv_m, require_gap_ok=True)
        if not ok_gap.empty and "score_gap" in ok_gap.columns:
            valid_gaps = pd.to_numeric(ok_gap["score_gap"], errors="coerce").dropna()
            if not valid_gaps.empty:
                mean_gap = float(valid_gaps.mean())
                top_gap = _pick_extreme(ok_gap, "score_gap", ["year_month"], pick_max=True)
                if top_gap:
                    insights.append(
                        f"**Ảnh hưởng của giao trễ tới điểm đánh giá**: đơn đúng hạn cao hơn đơn giao trễ "
                        f"trung bình **{mean_gap:+.2f} điểm** (chênh lệch lớn nhất tháng **{top_gap[0]}**: {top_gap[1]:+.2f} điểm)."
                    )

    # 3. Theo bang x tháng
    if deliv_s is not None and not deliv_s.empty:
        ok_deliv_s = _sufficient_sample_df(deliv_s)
        top_state_late = _pick_extreme(ok_deliv_s, "late_rate", ["customer_state", "year_month"], pick_max=True)
        if top_state_late:
            insights.append(
                f"**Theo bang (giao hàng)**: tỷ lệ giao trễ cao nhất ở nhóm **{top_state_late[0]}** "
                f"({top_state_late[1] * 100:.2f}%)."
            )

    if sales_s is not None and not sales_s.empty:
        ok_sales_s = _sufficient_sample_df(sales_s)
        top_state_rev = _pick_extreme(ok_sales_s, "sum_revenue", ["customer_state", "year_month"], pick_max=True)
        if top_state_rev:
            insights.append(
                f"**Theo bang (doanh thu)**: doanh thu đặt mua cao nhất ở nhóm **{top_state_rev[0]}** "
                f"({top_state_rev[1]:,.2f})."
            )

    return insights


def _insights_marketing(kpi_tables: Dict[str, pd.DataFrame]) -> List[str]:
    insights: List[str] = []
    df_month = kpi_tables.get("kpi_lead_month")
    df_origin = kpi_tables.get("kpi_lead_origin")

    if df_month is not None and not df_month.empty:
        ok_m = _sufficient_sample_df(df_month)
        if ok_m.empty:
            insights.append(
                "**Xu hướng theo tháng**: chưa có tháng nào đủ mẫu trong khoảng chọn để so sánh tỷ lệ chuyển đổi."
            )
        else:
            top_l2d = _pick_extreme(ok_m, "lead_to_deal_rate", ["year_month"], pick_max=True)
            fast_close = _pick_extreme(ok_m, "avg_days_to_close", ["year_month"], pick_max=False)
            if top_l2d:
                insights.append(
                    f"**Chuyển đổi theo tháng**: tháng **{top_l2d[0]}** có tỷ lệ lead → deal cao nhất "
                    f"({top_l2d[1] * 100:.2f}%)."
                )
            if fast_close:
                insights.append(
                    f"**Thời gian chốt theo tháng**: nhanh nhất tháng **{fast_close[0]}** "
                    f"(trung bình {fast_close[1]:.2f} ngày)."
                )

    if df_origin is not None and not df_origin.empty:
        ok_o = _sufficient_sample_df(df_origin)
        n_small = len(df_origin) - len(ok_o)
        if ok_o.empty:
            insights.append("**Theo nguồn lead (toàn kỳ)**: toàn bộ nguồn đang ở nhóm mẫu nhỏ nên không so sánh.")
        else:
            top_o = _pick_extreme(ok_o, "lead_to_deal_rate", ["origin"], pick_max=True)
            low_o = _pick_extreme(ok_o, "lead_to_deal_rate", ["origin"], pick_max=False)
            if top_o and low_o and top_o[0] != low_o[0]:
                insights.append(
                    f"**Tỷ lệ chuyển đổi theo nguồn** (xét {len(ok_o)} nguồn đủ mẫu): cao nhất là **{top_o[0]}** "
                    f"({top_o[1] * 100:.2f}%), thấp nhất là **{low_o[0]}** ({low_o[1] * 100:.2f}%)."
                )
            elif top_o:
                insights.append(
                    f"**Tỷ lệ chuyển đổi theo nguồn**: **{top_o[0]}** đạt {top_o[1] * 100:.2f}%."
                )

            fast_o = _pick_extreme(ok_o, "avg_days_to_close", ["origin"], pick_max=False)
            slow_o = _pick_extreme(ok_o, "avg_days_to_close", ["origin"], pick_max=True)
            if fast_o and slow_o and fast_o[0] != slow_o[0]:
                insights.append(
                    f"**Thời gian chốt theo nguồn**: nhanh nhất là **{fast_o[0]}** ({fast_o[1]:.2f} ngày), "
                    f"chậm nhất là **{slow_o[0]}** ({slow_o[1]:.2f} ngày)."
                )
            if n_small > 0:
                insights.append(
                    f"**Nhóm mẫu nhỏ**: có **{n_small}** nguồn mang cờ mẫu nhỏ, không đưa vào so sánh trên."
                )

    return insights


def _insights_hanh_vi(kpi_tables: Dict[str, pd.DataFrame]) -> List[str]:
    insights: List[str] = []
    df_day = kpi_tables.get("kpi_funnel_day")
    if df_day is None or df_day.empty:
        return insights

    ok_d = _sufficient_sample_df(df_day)
    if ok_d.empty:
        insights.append(
            "**Hành vi duyệt web**: các ngày trong khoảng chọn đều mang cờ mẫu nhỏ nên không so sánh thứ hạng."
        )
        return insights

    top_conv = _pick_extreme(ok_d, "conversion_rate", ["session_date"], pick_max=True)
    low_conv = _pick_extreme(ok_d, "conversion_rate", ["session_date"], pick_max=False)
    if top_conv and low_conv and top_conv[0] != low_conv[0]:
        insights.append(
            f"**Tỷ lệ chuyển đổi phiên**: cao nhất ngày **{top_conv[0]}** ({top_conv[1] * 100:.2f}%), "
            f"thấp nhất ngày **{low_conv[0]}** ({low_conv[1] * 100:.2f}%)."
        )
    elif top_conv:
        insights.append(
            f"**Tỷ lệ chuyển đổi phiên**: ngày **{top_conv[0]}** đạt {top_conv[1] * 100:.2f}%."
        )

    top_abandon = _pick_extreme(ok_d, "abandon_rate", ["session_date"], pick_max=True)
    if top_abandon:
        insights.append(
            f"**Tỷ lệ bỏ giỏ**: cao nhất ngày **{top_abandon[0]}** ({top_abandon[1] * 100:.2f}%)."
        )

    step_map = [
        ("step_rate_home_view", "Trang chủ → Xem sản phẩm"),
        ("step_rate_view_cart", "Xem sản phẩm → Thêm giỏ"),
        ("step_rate_cart_purchase", "Thêm giỏ → Mua hàng"),
    ]
    step_means: List[Tuple[str, float]] = []
    for col_name, step_label in step_map:
        if col_name in ok_d.columns:
            vals = pd.to_numeric(ok_d[col_name], errors="coerce").dropna()
            if not vals.empty:
                step_means.append((step_label, float(vals.mean())))

    if step_means:
        weakest_step, weakest_rate = min(step_means, key=lambda item: item[1])
        insights.append(
            f"**Bước phễu rơi mạnh nhất** (trung bình trên {len(ok_d)} ngày đủ mẫu): "
            f"**{weakest_step}** có tỷ lệ đi tiếp thấp nhất ({weakest_rate * 100:.2f}%, "
            f"rơi khoảng {(1.0 - weakest_rate) * 100:.2f}%)."
        )

    if "avg_duration_seconds" in ok_d.columns:
        valid_dur = pd.to_numeric(ok_d["avg_duration_seconds"], errors="coerce").dropna()
        if not valid_dur.empty:
            insights.append(
                f"**Thời lượng phiên trung bình**: dao động từ **{valid_dur.min():,.1f}s** đến "
                f"**{valid_dur.max():,.1f}s** (tính trên phiên có từ 2 sự kiện trở lên)."
            )

    return insights


def generate_quick_insights(
    page_key: str,
    kpi_tables: Dict[str, pd.DataFrame],
) -> List[str]:
    """Sinh danh sách nhận định nhanh phù hợp với từng trang dashboard."""
    key = page_key.strip().lower()
    if key == "kinh_doanh":
        return _insights_kinh_doanh(kpi_tables)
    if key == "marketing":
        return _insights_marketing(kpi_tables)
    if key == "hanh_vi":
        return _insights_hanh_vi(kpi_tables)

    fallback: List[str] = []
    for tname, df in kpi_tables.items():
        if df is not None and not df.empty:
            ok_cnt = len(_sufficient_sample_df(df))
            fallback.append(
                f"Bảng `{tname}` có **{len(df):,}** dòng ({ok_cnt:,} dòng đủ mẫu)."
            )
    return fallback


def render_quick_insights(
    page_key: str,
    kpi_tables: Dict[str, pd.DataFrame],
) -> List[str]:
    """Hiển thị khối Nhận định nhanh trên trang Streamlit và trả về danh sách câu nhận định."""
    insights = generate_quick_insights(page_key, kpi_tables)
    st.divider()
    st.subheader("Nhận định nhanh")
    st.caption("Tóm tắt các điểm đáng chú ý trong khoảng dữ liệu đang chọn (chỉ tính nhóm đủ mẫu, không xếp hạng mẫu nhỏ).")
    if not insights:
        st.info("Chưa đủ dữ liệu để rút ra nhận định trong khoảng lọc hiện tại.")
        return []

    with st.container(border=True):
        for item in insights:
            st.markdown(f"- {item}")
    return insights
