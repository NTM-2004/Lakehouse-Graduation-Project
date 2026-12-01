{{
  config(
    materialized='table',
    schema='silver'
  )
}}

{#
  B-313 | Mẫu: M-03 | Owner: Kiên | Reviewer: Minh
  Bảng reject mức 1 của order_payments: dòng thiếu order_id hoặc payment_sequential không ép được sang INTEGER.
#}

WITH bronze_src AS (
    SELECT
        order_id,
        payment_sequential,
        payment_type,
        payment_installments,
        payment_value,
        batch_id,
        source_file,
        ingested_at,
        NULLIF(TRIM(order_id), '') AS clean_order_id,
        NULLIF(TRIM(payment_sequential), '') AS raw_payment_sequential,
        {{ safe_cast("NULLIF(TRIM(payment_sequential), '')", 'INTEGER') }} AS casted_payment_sequential
    FROM {{ source('bronze_olist', 'order_payments') }}
),

evaluated AS (
    SELECT
        order_id,
        payment_sequential,
        payment_type,
        payment_installments,
        payment_value,
        batch_id,
        source_file,
        ingested_at,
        {{ build_reject_reason([
            ("clean_order_id IS NULL", "MISSING_ORDER_ID"),
            ("raw_payment_sequential IS NULL", "MISSING_PAYMENT_SEQUENTIAL"),
            ("raw_payment_sequential IS NOT NULL AND casted_payment_sequential IS NULL", "INVALID_PAYMENT_SEQUENTIAL")
        ]) }} AS reject_reason
    FROM bronze_src
)

SELECT
    order_id,
    payment_sequential,
    payment_type,
    payment_installments,
    payment_value,
    batch_id,
    source_file,
    ingested_at,
    reject_reason
FROM evaluated
WHERE {{ is_reject('reject_reason') }}
