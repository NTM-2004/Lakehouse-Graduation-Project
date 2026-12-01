"""
streamlit/report_exporter.py - Xuất báo cáo đơn giản (Markdown & HTML) từ trang Dashboard Streamlit
Tác giả phụ trách: Minh | Reviewer: Hoàng
Tham chiếu:
- Design Serving: Mục III (Dashboard ba trang, Quy tắc hiển thị, Executive Summary)
- Requirement v3: F14, F15

Chức năng:
- Gộp thông tin bộ lọc, Nhận định nhanh (tự động), Executive Summary (AI nếu đã sinh),
  bảng số liệu KPI đang hiển thị, cùng Cách tính KPI & Ghi chú giới hạn thành tệp `.md` hoặc `.html`.
- Chỉ dùng thư viện chuẩn Python và pandas (không phụ thuộc trình tạo PDF ngoài).
"""

from __future__ import annotations

import datetime
import html
import re
from typing import Dict, Iterable, List, Optional

import pandas as pd

import display_rules


def _format_cell_text(val: object) -> str:
    """Định dạng gọn giá trị ô bảng khi xuất báo cáo (NULL -> '— (không đủ dữ liệu)')."""
    if display_rules.is_missing(val):
        return display_rules.NULL_LABEL
    if isinstance(val, bool):
        return "Có" if val else "Không"
    if isinstance(val, float):
        return f"{val:,.4f}".rstrip("0").rstrip(".")
    if isinstance(val, int):
        return f"{val:,}"
    if hasattr(val, "isoformat"):
        return val.isoformat()
    return str(val)


def _df_to_markdown_table(df: pd.DataFrame) -> str:
    """Chuyển DataFrame sang bảng Markdown chuẩn, giữ đủ cột và dòng đang hiển thị."""
    if df is None or df.empty:
        return "_Không có dữ liệu trong phạm vi bộ lọc._"

    headers = [str(c).replace("|", "\\|") for c in df.columns]
    lines = [
        "| " + " | ".join(headers) + " |",
        "| " + " | ".join(["---"] * len(headers)) + " |",
    ]
    for _, row in df.iterrows():
        cells = [_format_cell_text(v).replace("|", "\\|").replace("\n", " ") for v in row]
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def _df_to_html_table(df: pd.DataFrame) -> str:
    """Chuyển DataFrame sang bảng HTML gọn đẹp, tô nền vàng nhẹ cho dòng mẫu nhỏ."""
    if df is None or df.empty:
        return "<p><em>Không có dữ liệu trong phạm vi bộ lọc.</em></p>"

    header_html = "".join(f"<th>{html.escape(str(c))}</th>" for c in df.columns)
    body_rows: List[str] = []
    has_small_col = "is_small_sample" in df.columns

    for _, row in df.iterrows():
        is_small_row = (
            has_small_col
            and not display_rules.is_missing(row["is_small_sample"])
            and bool(row["is_small_sample"])
        )
        row_cls = ' class="small-sample"' if is_small_row else ""
        cells = "".join(f"<td>{html.escape(_format_cell_text(v))}</td>" for v in row)
        body_rows.append(f"<tr{row_cls}>{cells}</tr>")

    return (
        "<div class='table-wrap'><table>"
        f"<thead><tr>{header_html}</tr></thead>"
        f"<tbody>{''.join(body_rows)}</tbody>"
        "</table></div>"
    )


def _inline_md_to_html(text: str) -> str:
    """Chuyển đổi tối giản in đậm (**text**) và code (`text`) sang HTML an toàn."""
    escaped = html.escape(text)
    escaped = re.sub(r"\*\*(.+?)\*\*", r"<strong>\1</strong>", escaped)
    escaped = re.sub(r"`(.+?)`", r"<code>\1</code>", escaped)
    return escaped


def build_markdown_report(
    page_title: str,
    filter_description: str,
    quick_insights_list: List[str],
    kpi_tables: Dict[str, pd.DataFrame],
    uc_list: Iterable[str],
    ai_summary: Optional[str] = None,
) -> str:
    """Sinh nội dung báo cáo định dạng Markdown (.md)."""
    exported_at = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    notes = [item for item in display_rules.get_notes_by_uc(uc_list) if item["note"]]
    formulas = display_rules.get_formulas_by_uc(uc_list)

    sections: List[str] = [
        f"# Báo cáo: {page_title}",
        "",
        f"- **Thời điểm xuất:** {exported_at}",
        f"- **Phạm vi dữ liệu:** {filter_description}",
        "",
        "## 1. Nhận định nhanh",
        "",
    ]

    if quick_insights_list:
        sections.extend(f"- {line}" for line in quick_insights_list)
    else:
        sections.append("_Chưa đủ dữ liệu để rút ra nhận định._")

    sections.extend(["", "## 2. Tóm tắt AI (Google Gemini)", ""])
    if ai_summary and ai_summary.strip():
        sections.append("> *Nội dung do Google Gemini tạo từ bảng KPI đang hiển thị.*")
        sections.append("")
        sections.append(ai_summary.strip())
    else:
        sections.append("_Chưa tạo tóm tắt AI tại thời điểm xuất báo cáo._")

    sections.extend(["", "## 3. Bảng số liệu KPI", ""])
    for table_name, df in kpi_tables.items():
        sections.append(f"### Bảng `{table_name}` ({0 if df is None else len(df):,} dòng)")
        sections.append("")
        sections.append(_df_to_markdown_table(df))
        sections.append("")

    if formulas:
        sections.extend(["## 4. Cách tính KPI", ""])
        sections.append("| Tên KPI | Ý nghĩa | Cách tính | Quy tắc mẫu nhỏ |")
        sections.append("| --- | --- | --- | --- |")
        for item in formulas:
            sections.append(
                "| "
                + " | ".join(
                    [
                        item["kpi_name"].replace("|", "\\|"),
                        item["meaning"].replace("|", "\\|"),
                        item["formula"].replace("|", "\\|"),
                        item["small_sample_rule"].replace("|", "\\|"),
                    ]
                )
                + " |"
            )
        sections.append("")

    if notes:
        sections.extend(["## 5. Ghi chú giới hạn dữ liệu", ""])
        for item in notes:
            sections.append(f"- **{item['kpi_name']}**: {item['note']}")
        sections.append("")

    return "\n".join(sections)


def build_html_report(
    page_title: str,
    filter_description: str,
    quick_insights_list: List[str],
    kpi_tables: Dict[str, pd.DataFrame],
    uc_list: Iterable[str],
    ai_summary: Optional[str] = None,
) -> str:
    """Sinh nội dung báo cáo định dạng HTML (.html) hỗ trợ tiếng Việt UTF-8 và in PDF (Ctrl+P)."""
    exported_at = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    notes = [item for item in display_rules.get_notes_by_uc(uc_list) if item["note"]]
    formulas = display_rules.get_formulas_by_uc(uc_list)

    if quick_insights_list:
        insights_html = (
            "<ul>"
            + "".join(f"<li>{_inline_md_to_html(line)}</li>" for line in quick_insights_list)
            + "</ul>"
        )
    else:
        insights_html = "<p><em>Chưa có đủ dữ liệu để sinh nhận định nhanh.</em></p>"

    if ai_summary and ai_summary.strip():
        ai_lines = [
            f"<p>{_inline_md_to_html(line)}</p>"
            for line in ai_summary.strip().splitlines()
            if line.strip()
        ]
        ai_html = (
            "<div class='ai-box'>"
            "<div class='ai-badge'>Nội dung do AI tạo (Google Gemini)</div>"
            + "".join(ai_lines)
            + "</div>"
        )
    else:
        ai_html = "<p><em>Chưa tạo Executive Summary (AI) tại thời điểm xuất báo cáo.</em></p>"

    tables_html_parts: List[str] = []
    for table_name, df in kpi_tables.items():
        row_count = 0 if df is None else len(df)
        tables_html_parts.append(
            f"<h3>Bảng <code>{html.escape(table_name)}</code> ({row_count:,} dòng)</h3>"
            + _df_to_html_table(df)
        )

    formulas_html = ""
    if formulas:
        f_rows = "".join(
            "<tr>"
            f"<td><strong>{html.escape(item['kpi_name'])}</strong></td>"
            f"<td>{html.escape(item['meaning'])}</td>"
            f"<td>{html.escape(item['formula'])}</td>"
            f"<td>{html.escape(item['small_sample_rule'])}</td>"
            "</tr>"
            for item in formulas
        )
        formulas_html = (
            "<h2>4. Cách tính KPI</h2>"
            "<div class='table-wrap'><table>"
            "<thead><tr><th>Tên KPI</th><th>Ý nghĩa</th>"
            "<th>Cách tính</th><th>Quy tắc mẫu nhỏ</th></tr></thead>"
            f"<tbody>{f_rows}</tbody></table></div>"
        )

    notes_html = ""
    if notes:
        n_items = "".join(
            f"<li><strong>{html.escape(item['kpi_name'])}</strong>: {html.escape(item['note'])}</li>"
            for item in notes
        )
        notes_html = f"<h2>5. Ghi chú giới hạn dữ liệu</h2><ul>{n_items}</ul>"

    return f"""<!DOCTYPE html>
<html lang="vi">
<head>
  <meta charset="utf-8" />
  <title>Báo cáo Dashboard - {html.escape(page_title)}</title>
  <style>
    body {{
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Arial, sans-serif;
      color: #1f2937;
      max-width: 1120px;
      margin: 24px auto;
      padding: 0 20px;
      line-height: 1.55;
    }}
    h1 {{ color: #111827; border-bottom: 2px solid #e5e7eb; padding-bottom: 8px; }}
    h2 {{ color: #1d4ed8; margin-top: 28px; }}
    h3 {{ color: #374151; margin-top: 18px; }}
    .meta {{ background: #f8fafc; border: 1px solid #e2e8f0; border-radius: 6px; padding: 12px 16px; }}
    .ai-box {{ background: #eff6ff; border-left: 4px solid #2563eb; padding: 12px 16px; border-radius: 4px; }}
    .ai-badge {{ font-weight: 600; color: #1e40af; margin-bottom: 6px; }}
    .table-wrap {{ overflow-x: auto; margin-top: 8px; }}
    table {{ border-collapse: collapse; width: 100%; font-size: 13px; }}
    th, td {{ border: 1px solid #d1d5db; padding: 6px 8px; text-align: left; }}
    th {{ background: #f3f4f6; font-weight: 600; }}
    tr.small-sample {{ background: #fff3cd; }}
    code {{ background: #f1f5f9; padding: 1px 4px; border-radius: 3px; font-size: 12px; }}
    @media print {{
      body {{ margin: 0; max-width: none; }}
      .table-wrap {{ overflow: visible; }}
    }}
  </style>
</head>
<body>
  <h1>Báo cáo: {html.escape(page_title)}</h1>
  <div class="meta">
    <div><strong>Thời điểm xuất:</strong> {html.escape(exported_at)}</div>
    <div><strong>Phạm vi dữ liệu:</strong> {html.escape(filter_description)}</div>
    <div><small>Dòng nền vàng là nhóm mang cờ mẫu nhỏ (<code>is_small_sample = true</code>).</small></div>
  </div>

  <h2>1. Nhận định nhanh</h2>
  {insights_html}

  <h2>2. Tóm tắt AI (Google Gemini)</h2>
  {ai_html}

  <h2>3. Bảng số liệu KPI</h2>
  {"".join(tables_html_parts)}

  {formulas_html}
  {notes_html}
</body>
</html>
"""
