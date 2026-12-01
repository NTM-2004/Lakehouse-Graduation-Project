{#
  B-019 | Mẫu: M-02 | Ghép lý do reject mức 1 (ngăn cách ';') cho các bảng *_rejects.
  Owner: Minh | Reviewer: Kiên
#}

{% macro build_reject_reason(conditions_with_reasons) %}
  {% if not conditions_with_reasons %}
    CAST(NULL AS VARCHAR)
  {% else %}
    NULLIF(
      TRIM(BOTH ';' FROM (
        {% for cond, reason in conditions_with_reasons %}
          (CASE WHEN {{ cond }} THEN '{{ reason }};' ELSE '' END)
          {%- if not loop.last %} || {% endif %}
        {% endfor %}
      )),
      ''
    )
  {% endif %}
{% endmacro %}

{% macro is_reject(reject_reason_col) %}
  ({{ reject_reason_col }} IS NOT NULL AND TRIM({{ reject_reason_col }}) != '')
{% endmacro %}
