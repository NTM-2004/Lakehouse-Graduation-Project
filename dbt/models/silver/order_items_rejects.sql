{{
  config(
    materialized='table',
    schema='silver'
  )
}}

{#
  B-311 | Mẫu: M-03 | Owner: Kiên | Reviewer: Minh
  Bảng reject mức 1 của order_items: dòng thiếu order_id, order_item_id hỏng hoặc price <= 0/không hợp lệ.
#}

WITH bronze_src AS (
    SELECT
        order_id,
        order_item_id,
        product_id,
        seller_id,
        shipping_limit_date,
        price,
        freight_value,
        batch_id,
        source_file,
        ingested_at,
        NULLIF(TRIM(order_id), '') AS clean_order_id,
        NULLIF(TRIM(order_item_id), '') AS raw_order_item_id,
        {{ safe_cast("NULLIF(TRIM(order_item_id), '')", 'INTEGER') }} AS casted_order_item_id,
        NULLIF(TRIM(price), '') AS raw_price,
        {{ safe_cast("NULLIF(TRIM(price), '')", 'DECIMAL(10, 2)') }} AS casted_price
    FROM {{ source('bronze_olist', 'order_items') }}
),

evaluated AS (
    SELECT
        order_id,
        order_item_id,
        product_id,
        seller_id,
        shipping_limit_date,
        price,
        freight_value,
        batch_id,
        source_file,
        ingested_at,
        {{ build_reject_reason([
            ("clean_order_id IS NULL", "MISSING_ORDER_ID"),
            ("raw_order_item_id IS NULL", "MISSING_ORDER_ITEM_ID"),
            ("raw_order_item_id IS NOT NULL AND casted_order_item_id IS NULL", "INVALID_ORDER_ITEM_ID"),
            ("raw_price IS NULL", "MISSING_PRICE"),
            ("raw_price IS NOT NULL AND casted_price IS NULL", "INVALID_PRICE"),
            ("casted_price IS NOT NULL AND casted_price <= 0", "NON_POSITIVE_PRICE")
        ]) }} AS reject_reason
    FROM bronze_src
)

SELECT
    order_id,
    order_item_id,
    product_id,
    seller_id,
    shipping_limit_date,
    price,
    freight_value,
    batch_id,
    source_file,
    ingested_at,
    reject_reason
FROM evaluated
WHERE {{ is_reject('reject_reason') }}
