{#
  B-018 | Mẫu: M-02 | Tính cờ mẫu nhỏ (is_small_sample, is_small_gap_group) theo ngưỡng trong dbt_project.yml.
  Owner: Minh | Reviewer: Kiên
#}

{% macro is_small_sample(n_obs_col, orders_col=none) %}
  (CASE
    WHEN {{ n_obs_col }} < {{ var('small_sample_group', 30) }}
    {% if orders_col is not none %}
      OR {{ orders_col }} < {{ var('small_sample_orders', 100) }}
    {% endif %}
    THEN true
    ELSE false
  END)
{% endmacro %}

{% macro is_small_gap_group(n_scored_on_time_col, n_scored_late_col) %}
  (CASE
    WHEN {{ n_scored_on_time_col }} < {{ var('small_sample_group', 30) }}
      OR {{ n_scored_late_col }} < {{ var('small_sample_group', 30) }}
    THEN true
    ELSE false
  END)
{% endmacro %}
