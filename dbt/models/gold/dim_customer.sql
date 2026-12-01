{#
  B-401 | Mẫu: M-05 | Owner: Kiên | Reviewer: Minh
  Dimension khách hàng: 1 dòng = 1 customer_id (mỗi đơn có 1 customer_id, không gộp theo customer_unique_id).
#}

{{
  config(
    materialized='table',
    schema='gold'
  )
}}

SELECT
    customer_id,
    customer_unique_id,
    customer_city,
    customer_state
FROM {{ ref('customers') }}
