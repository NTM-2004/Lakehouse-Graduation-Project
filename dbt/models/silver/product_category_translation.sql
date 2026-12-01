{{
  config(
    materialized='table',
    schema='silver'
  )
}}

{#
  B-301 | Mẫu: M-03 | Owner: Kiên | Reviewer: Minh
  Đọc bronze_olist.product_category_translation -> chuẩn hóa chuỗi và lọc lỗi mức 1 (thiếu product_category_name).
#}

WITH bronze_src AS (
    SELECT
        NULLIF(TRIM(product_category_name), '') AS clean_product_category_name,
        NULLIF(TRIM(product_category_name_english), '') AS clean_product_category_name_english,
        NULLIF(TRIM(source_file), '') AS clean_source_file,
        NULLIF(TRIM(batch_id), '') AS clean_batch_id
    FROM {{ source('bronze_olist', 'product_category_translation') }}
),

evaluated AS (
    SELECT
        *,
        {{ build_reject_reason([
            ("clean_product_category_name IS NULL", "MISSING_PRODUCT_CATEGORY_NAME")
        ]) }} AS reject_reason
    FROM bronze_src
)

SELECT
    CAST(clean_product_category_name AS VARCHAR) AS product_category_name,
    CAST(clean_product_category_name_english AS VARCHAR) AS product_category_name_english,
    CAST(clean_source_file AS VARCHAR) AS source_file,
    CAST(clean_batch_id AS VARCHAR) AS batch_id
FROM evaluated
WHERE NOT {{ is_reject('reject_reason') }}
