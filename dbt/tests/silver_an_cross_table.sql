{#
  B-323 | Owner: Kiên | Reviewer: Minh | Mức: warn
  Đối chiếu bất thường liên bảng sau batch cuối với seed an_expected: AN-04 (đơn không có dòng hàng) và AN-07 (lệch thanh toán > 1 xu).
#}

{{ config(severity='warn') }}

{% if is_final_batch() %}
WITH orders_without_items AS (
    SELECT
        'AN-04' AS an_id,
        'orders' AS table_name,
        COUNT(*) AS actual_count
    FROM {{ ref('orders') }} o
    LEFT JOIN (
        SELECT DISTINCT order_id
        FROM {{ ref('order_items') }}
    ) oi
        ON o.order_id = oi.order_id
    WHERE oi.order_id IS NULL
),

item_totals_cents AS (
    SELECT
        order_id,
        SUM(
            CAST(ROUND(price * 100, 0) AS BIGINT)
            + CAST(ROUND(freight_value * 100, 0) AS BIGINT)
        ) AS items_total_cents
    FROM {{ ref('order_items') }}
    GROUP BY order_id
),

payment_totals_cents AS (
    SELECT
        order_id,
        SUM(CAST(ROUND(payment_value * 100, 0) AS BIGINT)) AS payments_total_cents
    FROM {{ ref('order_payments') }}
    GROUP BY order_id
),

payment_diff_gt_1_cent AS (
    SELECT
        'AN-07' AS an_id,
        'order_payments' AS table_name,
        COUNT(*) AS actual_count
    FROM item_totals_cents it
    INNER JOIN payment_totals_cents pt
        ON it.order_id = pt.order_id
    WHERE ABS(pt.payments_total_cents - it.items_total_cents) > 1
),

actual_counts AS (
    SELECT an_id, table_name, actual_count FROM orders_without_items
    UNION ALL
    SELECT an_id, table_name, actual_count FROM payment_diff_gt_1_cent
),

expected_counts AS (
    SELECT
        an_id,
        table_name,
        expected_count
    FROM {{ ref('an_expected') }}
    WHERE (an_id = 'AN-04' AND table_name = 'orders')
       OR (an_id = 'AN-07' AND table_name = 'order_payments')
)

SELECT
    e.an_id,
    e.table_name,
    a.actual_count,
    e.expected_count
FROM expected_counts e
LEFT JOIN actual_counts a
    ON e.an_id = a.an_id
   AND e.table_name = a.table_name
WHERE COALESCE(a.actual_count, -1) != e.expected_count
{% else %}
SELECT
    CAST(NULL AS VARCHAR) AS an_id,
    CAST(NULL AS VARCHAR) AS table_name,
    CAST(NULL AS BIGINT) AS actual_count,
    CAST(NULL AS INTEGER) AS expected_count
FROM (VALUES (1)) AS _empty(x)
WHERE 1 = 0
{% endif %}
