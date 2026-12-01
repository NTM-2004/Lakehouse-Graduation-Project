{#
  B-018 | Mẫu: M-02 | Tính số ngày lịch nguyên (end_date - start_date).
  Owner: Minh | Reviewer: Kiên
#}

{% macro calendar_days(end_date_col, start_date_col) %}
  DATEDIFF(CAST({{ end_date_col }} AS DATE), CAST({{ start_date_col }} AS DATE))
{% endmacro %}
