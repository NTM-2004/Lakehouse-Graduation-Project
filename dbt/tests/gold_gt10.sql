{#
  B-426 | Mẫu: M-07 | Owner: Kiên | Reviewer: Minh | Mức: error
  GT-10: Kiểm tra logic cờ is_canceled (canceled/unavailable) và is_valid_order (không hủy và có ít nhất 1 dòng hàng).
#}

{{ config(severity='error') }}

SELECT
    order_id,
    order_status,
    n_items,
    is_canceled,
    is_valid_order
FROM {{ ref('fact_order') }}
WHERE is_canceled IS NULL
   OR is_valid_order IS NULL
   OR is_canceled != (COALESCE(order_status, '') IN ('canceled', 'unavailable'))
   OR is_valid_order != (NOT is_canceled AND n_items > 0)
