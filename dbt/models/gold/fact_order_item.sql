{#
  B-406 | Mẫu: M-05 | Owner: Kiên | Reviewer: Minh
  Fact dòng hàng: grain (order_id, order_item_id), LEFT JOIN silver.orders lấy purchase_date để giữ đủ dòng khớp GT-04.
#}

{{
  config(
    materialized='table',
    schema='gold'
  )
}}

SELECT
    oi.order_id,
    oi.order_item_id,
    oi.product_id,
    oi.seller_id,
    oi.price,
    CAST(o.order_purchase_timestamp AS DATE) AS purchase_date,
    oi.batch_id
FROM {{ ref('order_items') }} oi
LEFT JOIN {{ ref('orders') }} o
    ON oi.order_id = o.order_id
