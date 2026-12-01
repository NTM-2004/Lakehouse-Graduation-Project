{{
  config(
    materialized='table',
    schema='silver'
  )
}}

{#
  B-301 | Mẫu: M-03 | Owner: Kiên | Reviewer: Minh
  Bảng reject mức 1 của product_category_translation: dòng thiếu product_category_name.
#}

WITH bronze_src AS (
    SELECT
        product_category_name,
        product_category_name_english,
        batch_id,
        source_file,
        ingested_at,
        NULLIF(TRIM(product_category_name), '') AS clean_product_category_name
    FROM {{ source('bronze_olist', 'product_category_translation') }}
),

evaluated AS (
    SELECT
        product_category_name,
        product_category_name_english,
        batch_id,
        source_file,
        ingested_at,
        {{ build_reject_reason([
            ("clean_product_category_name IS NULL", "MISSING_PRODUCT_CATEGORY_NAME")
        ]) }} AS reject_reason
    FROM bronze_src
)

SELECT
    product_category_name,
    product_category_name_english,
    batch_id,
    source_file,
    ingested_at,
    reject_reason
FROM evaluated
WHERE {{ is_reject('reject_reason') }}
