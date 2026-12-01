{#
  B-403 | Mẫu: M-05 | Owner: Kiên | Reviewer: Minh
  Dimension người bán: 1 dòng = 1 seller_id (seller_city đã chuẩn hóa ở Silver).
#}

{{
  config(
    materialized='table',
    schema='gold'
  )
}}

SELECT
    seller_id,
    seller_city,
    seller_state
FROM {{ ref('sellers') }}
