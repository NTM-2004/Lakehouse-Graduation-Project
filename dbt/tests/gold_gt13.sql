{#
  B-429 | Mẫu: M-07 | Owner: Minh | Reviewer: Hoàng | Mức: error
  GT-13: Kiểm tra tính đơn điệu phễu chặt (n_sessions >= home >= view >= cart >= purchase >= 0) ở kpi_funnel_day và kpi_funnel_month.
#}

{{ config(severity='error') }}

SELECT
    'kpi_funnel_day' AS table_name,
    CAST(session_date AS VARCHAR) AS slice_key,
    n_sessions,
    n_reach_home,
    n_reach_view,
    n_reach_cart,
    n_reach_purchase
FROM {{ ref('kpi_funnel_day') }}
WHERE n_sessions < n_reach_home
   OR n_reach_home < n_reach_view
   OR n_reach_view < n_reach_cart
   OR n_reach_cart < n_reach_purchase
   OR n_reach_purchase < 0

UNION ALL

SELECT
    'kpi_funnel_month' AS table_name,
    year_month AS slice_key,
    n_sessions,
    n_reach_home,
    n_reach_view,
    n_reach_cart,
    n_reach_purchase
FROM {{ ref('kpi_funnel_month') }}
WHERE n_sessions < n_reach_home
   OR n_reach_home < n_reach_view
   OR n_reach_view < n_reach_cart
   OR n_reach_cart < n_reach_purchase
   OR n_reach_purchase < 0
