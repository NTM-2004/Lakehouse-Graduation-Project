{#
  B-418 | Mẫu: M-07 | Owner: Hoàng | Reviewer: Minh | Mức: error
  GT-02: Kiểm tra tính duy nhất theo đúng grain cho 4 bảng fact (order, order_item, lead, session).
#}

{{ config(severity='error') }}

SELECT 'fact_order' AS fact_table, order_id AS grain_key, COUNT(*) AS dup_cnt
FROM {{ ref('fact_order') }}
GROUP BY order_id
HAVING COUNT(*) > 1

UNION ALL

SELECT 'fact_order_item' AS fact_table, order_id || '|' || CAST(order_item_id AS VARCHAR) AS grain_key, COUNT(*) AS dup_cnt
FROM {{ ref('fact_order_item') }}
GROUP BY order_id, order_item_id
HAVING COUNT(*) > 1

UNION ALL

SELECT 'fact_lead' AS fact_table, mql_id AS grain_key, COUNT(*) AS dup_cnt
FROM {{ ref('fact_lead') }}
GROUP BY mql_id
HAVING COUNT(*) > 1

UNION ALL

SELECT 'fact_session' AS fact_table, session_id AS grain_key, COUNT(*) AS dup_cnt
FROM {{ ref('fact_session') }}
GROUP BY session_id
HAVING COUNT(*) > 1
