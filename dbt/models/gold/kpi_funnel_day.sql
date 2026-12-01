{#
  B-415 | Mẫu: M-06 | Owner: Minh | Reviewer: Hoàng
  KPI phễu hành vi UC-04 theo ngày (phễu chặt: bước sau chỉ tính khi phiên đạt đủ các bước trước; mẫu nhỏ < 30 phiên).
#}

{{
  config(
    materialized='table',
    schema='gold'
  )
}}

WITH base AS (
    SELECT
        f.session_date,
        COUNT(*) AS n_sessions,
        SUM(CASE WHEN f.has_home THEN 1 ELSE 0 END) AS n_reach_home,
        SUM(CASE WHEN f.has_home AND f.has_product_view THEN 1 ELSE 0 END) AS n_reach_view,
        SUM(CASE WHEN f.has_home AND f.has_product_view AND f.has_add_to_cart THEN 1 ELSE 0 END) AS n_reach_cart,
        SUM(CASE WHEN f.has_home AND f.has_product_view AND f.has_add_to_cart AND f.has_purchase THEN 1 ELSE 0 END) AS n_reach_purchase,
        SUM(CASE WHEN f.has_purchase THEN 1 ELSE 0 END) AS n_purchase_sessions,
        SUM(CASE WHEN f.has_add_to_cart THEN 1 ELSE 0 END) AS n_cart_sessions,
        SUM(CASE WHEN f.has_add_to_cart AND NOT f.has_purchase THEN 1 ELSE 0 END) AS n_cart_abandoned_sessions,
        SUM(CASE WHEN f.n_events >= 2 THEN 1 ELSE 0 END) AS n_sessions_ge2,
        COALESCE(SUM(CASE WHEN f.n_events >= 2 THEN f.duration_seconds END), 0) AS sum_duration_seconds
    FROM {{ ref('fact_session') }} f
    INNER JOIN {{ ref('dim_date') }} d
        ON f.session_date = d."date"
    GROUP BY f.session_date
)

SELECT
    session_date,
    n_sessions,
    n_reach_home,
    n_reach_view,
    n_reach_cart,
    n_reach_purchase,
    n_purchase_sessions,
    n_cart_sessions,
    n_cart_abandoned_sessions,
    n_sessions_ge2,
    sum_duration_seconds,
    CASE
        WHEN n_sessions > 0 THEN CAST(n_purchase_sessions AS DOUBLE) / n_sessions
        ELSE NULL
    END AS conversion_rate,
    CASE
        WHEN n_cart_sessions > 0 THEN CAST(n_cart_abandoned_sessions AS DOUBLE) / n_cart_sessions
        ELSE NULL
    END AS abandon_rate,
    CASE
        WHEN n_sessions_ge2 > 0 THEN CAST(sum_duration_seconds AS DOUBLE) / n_sessions_ge2
        ELSE NULL
    END AS avg_duration_seconds,
    CASE
        WHEN n_reach_home > 0 THEN CAST(n_reach_view AS DOUBLE) / n_reach_home
        ELSE NULL
    END AS step_rate_home_view,
    CASE
        WHEN n_reach_view > 0 THEN CAST(n_reach_cart AS DOUBLE) / n_reach_view
        ELSE NULL
    END AS step_rate_view_cart,
    CASE
        WHEN n_reach_cart > 0 THEN CAST(n_reach_purchase AS DOUBLE) / n_reach_cart
        ELSE NULL
    END AS step_rate_cart_purchase,
    n_sessions AS n_obs,
    {{ is_small_sample('n_sessions') }} AS is_small_sample
FROM base
