{{
  config(
    materialized='table',
    schema='silver'
  )
}}

{#
  B-303 | Mẫu: M-03 | Owner: Kiên | Reviewer: Minh
  Đọc bronze_olist.customers -> lọc lỗi mức 1 (thiếu customer_id), chuẩn hóa chuỗi và giữ nguyên mã bưu chính dạng chuỗi 5 ký tự.
#}

WITH bronze_src AS (
    SELECT
        NULLIF(TRIM(customer_id), '') AS clean_customer_id,
        NULLIF(TRIM(customer_unique_id), '') AS clean_customer_unique_id,
        NULLIF(TRIM(customer_zip_code_prefix), '') AS clean_customer_zip_code_prefix,
        NULLIF(TRIM(customer_city), '') AS clean_customer_city,
        UPPER(NULLIF(TRIM(customer_state), '')) AS clean_customer_state,
        NULLIF(TRIM(source_file), '') AS clean_source_file,
        NULLIF(TRIM(batch_id), '') AS clean_batch_id
    FROM {{ source('bronze_olist', 'customers') }}
),

evaluated AS (
    SELECT
        *,
        {{ build_reject_reason([
            ("clean_customer_id IS NULL", "MISSING_CUSTOMER_ID")
        ]) }} AS reject_reason
    FROM bronze_src
)

SELECT
    CAST(clean_customer_id AS VARCHAR) AS customer_id,
    CAST(clean_customer_unique_id AS VARCHAR) AS customer_unique_id,
    CAST(clean_customer_zip_code_prefix AS VARCHAR) AS customer_zip_code_prefix,
    CAST(clean_customer_city AS VARCHAR) AS customer_city,
    CAST(clean_customer_state AS VARCHAR) AS customer_state,
    CAST(clean_source_file AS VARCHAR) AS source_file,
    CAST(clean_batch_id AS VARCHAR) AS batch_id
FROM evaluated
WHERE NOT {{ is_reject('reject_reason') }}
