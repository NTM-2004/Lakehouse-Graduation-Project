{{
  config(
    materialized='table',
    schema='silver'
  )
}}

{#
  B-320 | Mẫu: M-03 | Owner: Minh | Reviewer: Hoàng
  Bảng reject mức 1 của Clickstream: giữ toàn bộ cột Bronze + reject_reason cho dòng is_parsed=false hoặc thiếu khóa bắt buộc.
#}

WITH bronze_src AS (
  SELECT
    user_id,
    session_id,
    order_id,
    product_id,
    outcome,
    event_type,
    amount,
    event_ts,
    raw_line,
    is_parsed,
    batch_id,
    source_file,
    ingested_at
  FROM {{ source('bronze_clickstream', 'clickstream_events') }}
),

evaluated AS (
  SELECT
    user_id,
    session_id,
    order_id,
    product_id,
    outcome,
    event_type,
    amount,
    event_ts,
    raw_line,
    is_parsed,
    batch_id,
    source_file,
    ingested_at,
    {{ build_reject_reason([
      ("is_parsed IS NULL OR is_parsed = false", "unparsed_log_line"),
      ("session_id IS NULL OR TRIM(session_id) = ''", "missing_session_id"),
      ("event_ts IS NULL", "missing_event_ts"),
      ("event_type IS NULL OR TRIM(event_type) = ''", "missing_event_type"),
      ("user_id IS NULL OR TRIM(user_id) = ''", "missing_user_id")
    ]) }} AS reject_reason
  FROM bronze_src
)

SELECT
  user_id,
  session_id,
  order_id,
  product_id,
  outcome,
  event_type,
  amount,
  event_ts,
  raw_line,
  is_parsed,
  batch_id,
  source_file,
  ingested_at,
  reject_reason
FROM evaluated
WHERE {{ is_reject('reject_reason') }}
