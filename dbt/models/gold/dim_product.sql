{#
  B-402 | Mẫu: M-05 | Owner: Kiên | Reviewer: Minh
  Dimension sản phẩm: 1 dòng = 1 product_id (product_category_en đã được ghép bản dịch ở Silver).
#}

{{
  config(
    materialized='table',
    schema='gold'
  )
}}

SELECT
    product_id,
    product_category_name,
    product_category_en
FROM {{ ref('products') }}
