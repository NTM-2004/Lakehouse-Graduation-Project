{#
  B-422 | Mẫu: M-07 | Owner: Minh | Reviewer: Hoàng | Mức: error
  GT-06: Đối chiếu purchase_amount trong fact_session khớp order_revenue trong fact_order (bỏ qua đơn mồ côi tạm ở batch giữa).
#}

{{ config(severity='error') }}

SELECT
    fs.session_id,
    fs.order_id,
    fs.purchase_amount,
    fo.order_revenue
FROM {{ ref('fact_session') }} fs
INNER JOIN {{ ref('fact_order') }} fo
    ON fs.order_id = fo.order_id
WHERE fs.order_id IS NOT NULL
  AND (
      fs.purchase_amount IS NULL
      OR fo.order_revenue IS NULL
      OR ABS(fs.purchase_amount - fo.order_revenue) > 0.005
  )
