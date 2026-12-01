{{
  config(
    materialized='table',
    schema='silver'
  )
}}

{#
  B-309 | Mẫu: M-03 | Owner: Kiên | Reviewer: Minh
  Bảng reject mức 1 của orders: dòng thiếu order_id hoặc thiếu/hỏng order_purchase_timestamp.
#}

WITH bronze_src AS (
    SELECT
        order_id,
        customer_id,
        order_status,
        order_purchase_timestamp,
        order_approved_at,
        order_delivered_carrier_date,
        order_delivered_customer_date,
        order_estimated_delivery_date,
        batch_id,
        source_file,
        ingested_at,
        NULLIF(TRIM(order_id), '') AS clean_order_id,
        NULLIF(TRIM(order_purchase_timestamp), '') AS raw_purchase_ts,
        {{ safe_cast("NULLIF(TRIM(order_purchase_timestamp), '')", 'TIMESTAMP') }} AS casted_purchase_ts
    FROM {{ source('bronze_olist', 'orders') }}
),

evaluated AS (
    SELECT
        order_id,
        customer_id,
        order_status,
        order_purchase_timestamp,
        order_approved_at,
        order_delivered_carrier_date,
        order_delivered_customer_date,
        order_estimated_delivery_date,
        batch_id,
        source_file,
        ingested_at,
        {{ build_reject_reason([
            ("clean_order_id IS NULL", "MISSING_ORDER_ID"),
            ("raw_purchase_ts IS NULL", "MISSING_ORDER_PURCHASE_TIMESTAMP"),
            ("raw_purchase_ts IS NOT NULL AND casted_purchase_ts IS NULL", "INVALID_ORDER_PURCHASE_TIMESTAMP")
        ]) }} AS reject_reason
    FROM bronze_src
)

SELECT
    order_id,
    customer_id,
    order_status,
    order_purchase_timestamp,
    order_approved_at,
    order_delivered_carrier_date,
    order_delivered_customer_date,
    order_estimated_delivery_date,
    batch_id,
    source_file,
    ingested_at,
    reject_reason
FROM evaluated
WHERE {{ is_reject('reject_reason') }}
