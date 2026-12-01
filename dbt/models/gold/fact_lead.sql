{#
  B-407 | Mẫu: M-05 | Owner: Hoàng | Reviewer: Kiên
  Fact Marketing Funnel: 1 dòng = 1 mql_id; không giữ seller_id (không nối Marketing với đơn hàng).
#}

{{
  config(
    materialized='table',
    schema='gold'
  )
}}

SELECT
    l.mql_id,
    l.first_contact_date,
    l.origin,
    l.has_deal,
    l.won_date,
    CASE
        WHEN l.has_deal AND l.won_date IS NOT NULL
        THEN CAST({{ calendar_days('l.won_date', 'l.first_contact_date') }} AS INTEGER)
        ELSE NULL
    END AS days_to_close,
    {{ has_flag('l.dq_flag', 'C1') }} AS is_close_time_excluded,
    l.batch_id
FROM {{ ref('leads') }} l
