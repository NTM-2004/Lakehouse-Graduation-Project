{#
  B-018 | Mẫu: M-02 | Chọn bản chụp có batch_seq lớn nhất cho mỗi khóa (orders, order_reviews, leads).
  Owner: Minh | Reviewer: Kiên
  - Join batch_seq (0..3) thay vì sort chuỗi batch_id (vì 'bulk_...' > '2018-06').
  - Join max_batch thay cho SELECT * EXCLUDE (Dremio không hỗ trợ); gọi sau bước tách reject mức 1.
#}

{% macro latest_snapshot(source_table, unique_key_cols, batch_id_col='batch_id') %}
  SELECT
    src.*
  FROM {{ source_table }} src
  INNER JOIN {{ ref('batch_seq') }} bs
    ON src.{{ batch_id_col }} = bs.batch_id
  INNER JOIN (
    SELECT
      {% if unique_key_cols is string %}
        src_inner.{{ unique_key_cols }},
      {% else %}
        {% for col in unique_key_cols %}
          src_inner.{{ col }},
        {% endfor %}
      {% endif %}
      MAX(bs_inner.batch_seq) AS max_batch_seq
    FROM {{ source_table }} src_inner
    INNER JOIN {{ ref('batch_seq') }} bs_inner
      ON src_inner.{{ batch_id_col }} = bs_inner.batch_id
    GROUP BY
      {% if unique_key_cols is string %}
        src_inner.{{ unique_key_cols }}
      {% else %}
        {% for col in unique_key_cols %}
          src_inner.{{ col }}{% if not loop.last %}, {% endif %}
        {% endfor %}
      {% endif %}
  ) mb
    ON {% if unique_key_cols is string %}
         (src.{{ unique_key_cols }} = mb.{{ unique_key_cols }} OR (src.{{ unique_key_cols }} IS NULL AND mb.{{ unique_key_cols }} IS NULL))
       {% else %}
         {% for col in unique_key_cols %}
           (src.{{ col }} = mb.{{ col }} OR (src.{{ col }} IS NULL AND mb.{{ col }} IS NULL)){% if not loop.last %} AND {% endif %}
         {% endfor %}
       {% endif %}
    AND bs.batch_seq = mb.max_batch_seq
{% endmacro %}
