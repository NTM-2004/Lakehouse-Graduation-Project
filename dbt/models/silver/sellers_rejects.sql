{{
  config(
    materialized='table',
    schema='silver'
  )
}}

{#
  B-305 | Mẫu: M-03 | Owner: Kiên | Reviewer: Minh
  Bảng reject mức 1 của sellers: dòng thiếu seller_id.
#}

WITH bronze_src AS (
    SELECT
        seller_id,
        seller_zip_code_prefix,
        seller_city,
        seller_state,
        batch_id,
        source_file,
        ingested_at,
        NULLIF(TRIM(seller_id), '') AS clean_seller_id
    FROM {{ source('bronze_olist', 'sellers') }}
),

evaluated AS (
    SELECT
        seller_id,
        seller_zip_code_prefix,
        seller_city,
        seller_state,
        batch_id,
        source_file,
        ingested_at,
        {{ build_reject_reason([
            ("clean_seller_id IS NULL", "MISSING_SELLER_ID")
        ]) }} AS reject_reason
    FROM bronze_src
)

SELECT
    seller_id,
    seller_zip_code_prefix,
    seller_city,
    seller_state,
    batch_id,
    source_file,
    ingested_at,
    reject_reason
FROM evaluated
WHERE {{ is_reject('reject_reason') }}
