{#
  B-019 | Mẫu: M-02 | Kiểm tra và ghép cột cờ chất lượng dq_flag (ngăn cách dấu phẩy; NULL là sạch).
  Owner: Minh | Reviewer: Kiên
#}

{% macro has_flag(flag_col, flag_code) %}
  (CASE
    WHEN {{ flag_col }} IS NULL THEN false
    {% if flag_code == 'T1' %}
      {# T1 có dạng T1:<cột> hoặc đứng một mình #}
      WHEN (',' || {{ flag_col }} || ',') LIKE '%,T1,%' OR (',' || {{ flag_col }} || ',') LIKE '%,T1:%' THEN true
    {% else %}
      WHEN (',' || {{ flag_col }} || ',') LIKE '%,' || '{{ flag_code }}' || ',%' THEN true
    {% endif %}
    ELSE false
  END)
{% endmacro %}

{% macro has_flag_prefix(flag_col, prefix) %}
  (CASE
    WHEN {{ flag_col }} IS NULL THEN false
    WHEN (',' || {{ flag_col }} || ',') LIKE '%,' || '{{ prefix }}' || ':%' THEN true
    ELSE false
  END)
{% endmacro %}

{% macro build_dq_flag(flag_expr_pairs) %}
  {# Ghép mã cờ bằng toán tử || chuẩn ANSI để tương thích Dremio; danh sách rỗng trả NULL #}
  {% if not flag_expr_pairs %}
    CAST(NULL AS VARCHAR)
  {% else %}
    NULLIF(
      TRIM(BOTH ',' FROM (
        {% for code, cond in flag_expr_pairs %}
          (CASE WHEN {{ cond }} THEN '{{ code }},' ELSE '' END)
          {%- if not loop.last %} || {% endif %}
        {% endfor %}
      )),
      ''
    )
  {% endif %}
{% endmacro %}
