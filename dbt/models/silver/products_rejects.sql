{{
  config(
    materialized='table',
    schema='silver'
  )
}}

{#
  B-307 | Mẫu: M-03 | Owner: Kiên | Reviewer: Minh
  Bảng reject mức 1 của products: giữ nguyên các cột Bronze (kể cả tên gốc 'lenght') cho dòng thiếu product_id.
#}

WITH bronze_src AS (
    SELECT
        product_id,
        product_category_name,
        product_name_lenght,
        product_description_lenght,
        product_photos_qty,
        product_weight_g,
        product_length_cm,
        product_height_cm,
        product_width_cm,
        batch_id,
        source_file,
        ingested_at,
        NULLIF(TRIM(product_id), '') AS clean_product_id
    FROM {{ source('bronze_olist', 'products') }}
),

evaluated AS (
    SELECT
        product_id,
        product_category_name,
        product_name_lenght,
        product_description_lenght,
        product_photos_qty,
        product_weight_g,
        product_length_cm,
        product_height_cm,
        product_width_cm,
        batch_id,
        source_file,
        ingested_at,
        {{ build_reject_reason([
            ("clean_product_id IS NULL", "MISSING_PRODUCT_ID")
        ]) }} AS reject_reason
    FROM bronze_src
)

SELECT
    product_id,
    product_category_name,
    product_name_lenght,
    product_description_lenght,
    product_photos_qty,
    product_weight_g,
    product_length_cm,
    product_height_cm,
    product_width_cm,
    batch_id,
    source_file,
    ingested_at,
    reject_reason
FROM evaluated
WHERE {{ is_reject('reject_reason') }}
