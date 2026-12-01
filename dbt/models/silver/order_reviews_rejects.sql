{{
  config(
    materialized='table',
    schema='silver'
  )
}}

{#
  B-315 | Mẫu: M-03 | Owner: Kiên | Reviewer: Minh
  Bảng reject mức 1 của order_reviews: dòng thiếu review_id hoặc order_id.
#}

WITH bronze_src AS (
    SELECT
        review_id,
        order_id,
        review_score,
        review_comment_title,
        review_comment_message,
        review_creation_date,
        review_answer_timestamp,
        batch_id,
        source_file,
        ingested_at,
        NULLIF(TRIM(review_id), '') AS clean_review_id,
        NULLIF(TRIM(order_id), '') AS clean_order_id
    FROM {{ source('bronze_olist', 'order_reviews') }}
),

evaluated AS (
    SELECT
        review_id,
        order_id,
        review_score,
        review_comment_title,
        review_comment_message,
        review_creation_date,
        review_answer_timestamp,
        batch_id,
        source_file,
        ingested_at,
        {{ build_reject_reason([
            ("clean_review_id IS NULL", "MISSING_REVIEW_ID"),
            ("clean_order_id IS NULL", "MISSING_ORDER_ID")
        ]) }} AS reject_reason
    FROM bronze_src
)

SELECT
    review_id,
    order_id,
    review_score,
    review_comment_title,
    review_comment_message,
    review_creation_date,
    review_answer_timestamp,
    batch_id,
    source_file,
    ingested_at,
    reject_reason
FROM evaluated
WHERE {{ is_reject('reject_reason') }}
