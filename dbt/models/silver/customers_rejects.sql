{{
  config(
    materialized='table',
    schema='silver'
  )
}}

{#
  B-303 | Mẫu: M-03 | Owner: Kiên | Reviewer: Minh
  Bảng reject mức 1 của customers: giữ dòng thiếu customer_id cùng cột reject_reason.
#}

WITH bronze_src AS (
    SELECT
        customer_id,
        customer_unique_id,
        customer_zip_code_prefix,
        customer_city,
        customer_state,
        batch_id,
        source_file,
        ingested_at,
        NULLIF(TRIM(customer_id), '') AS clean_customer_id
    FROM {{ source('bronze_olist', 'customers') }}
),

evaluated AS (
    SELECT
        customer_id,
        customer_unique_id,
        customer_zip_code_prefix,
        customer_city,
        customer_state,
        batch_id,
        source_file,
        ingested_at,
        {{ build_reject_reason([
            ("clean_customer_id IS NULL", "MISSING_CUSTOMER_ID")
        ]) }} AS reject_reason
    FROM bronze_src
)

SELECT
    customer_id,
    customer_unique_id,
    customer_zip_code_prefix,
    customer_city,
    customer_state,
    batch_id,
    source_file,
    ingested_at,
    reject_reason
FROM evaluated
WHERE {{ is_reject('reject_reason') }}
