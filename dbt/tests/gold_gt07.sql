{#
  B-423 | Mẫu: M-07 | Owner: Minh | Reviewer: Hoàng | Mức: error
  GT-07: Đảm bảo mỗi phiên chỉ có tối đa 1 sự kiện purchase để order_id và purchase_amount xác định duy nhất.
#}

{{ config(severity='error') }}

WITH silver_purchase_counts AS (
    SELECT
        session_id,
        COUNT(*) AS n_purchase_events
    FROM {{ ref('clickstream_events') }}
    WHERE event_type = 'purchase'
    GROUP BY session_id
)

SELECT
    fs.session_id,
    fs.has_purchase,
    COALESCE(sp.n_purchase_events, 0) AS n_purchase_events
FROM {{ ref('fact_session') }} fs
LEFT JOIN silver_purchase_counts sp
    ON fs.session_id = sp.session_id
WHERE COALESCE(sp.n_purchase_events, 0) > 1
   OR (fs.has_purchase AND COALESCE(sp.n_purchase_events, 0) != 1)
   OR (NOT fs.has_purchase AND COALESCE(sp.n_purchase_events, 0) != 0)
