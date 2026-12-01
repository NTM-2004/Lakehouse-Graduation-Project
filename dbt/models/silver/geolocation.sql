{{
  config(
    materialized='table',
    schema='silver'
  )
}}

{#
  B-317 | Mẫu: M-03 | Owner: Kiên | Reviewer: Minh
  Đọc bronze_olist.geolocation -> chuẩn hóa tên thành phố (bỏ dấu), gộp theo mã bưu chính (lấy tọa độ trung bình và city/state phổ biến nhất).
#}

WITH cleaned AS (
    SELECT
        NULLIF(TRIM(geolocation_zip_code_prefix), '') AS geolocation_zip_code_prefix,
        {{ safe_cast('geolocation_lat', 'DOUBLE') }} AS lat_val,
        {{ safe_cast('geolocation_lng', 'DOUBLE') }} AS lng_val,
        TRIM(
            REGEXP_REPLACE(
                REGEXP_REPLACE(
                    TRANSLATE(
                        REPLACE(LOWER(COALESCE(geolocation_city, '')), '´', ''''),
                        'áàâãäéèêëíìîïóòôõöúùûüçñ',
                        'aaaaaeeeeiiiiooooouuuucn'
                    ),
                    '\p{M}',
                    ''
                ),
                '\s+',
                ' '
            )
        ) AS norm_city,
        UPPER(NULLIF(TRIM(geolocation_state), '')) AS norm_state,
        NULLIF(TRIM(batch_id), '') AS batch_id
    FROM {{ source('bronze_olist', 'geolocation') }}
    WHERE NULLIF(TRIM(geolocation_zip_code_prefix), '') IS NOT NULL
),

coord_agg AS (
    SELECT
        geolocation_zip_code_prefix,
        AVG(lat_val) AS geolocation_lat,
        AVG(lng_val) AS geolocation_lng,
        CAST(COUNT(*) AS INTEGER) AS n_points,
        MAX(batch_id) AS batch_id
    FROM cleaned
    GROUP BY geolocation_zip_code_prefix
),

city_mode AS (
    SELECT
        geolocation_zip_code_prefix,
        norm_city AS geolocation_city
    FROM (
        SELECT
            geolocation_zip_code_prefix,
            norm_city,
            ROW_NUMBER() OVER (
                PARTITION BY geolocation_zip_code_prefix
                ORDER BY COUNT(*) DESC, norm_city ASC
            ) AS rn
        FROM cleaned
        GROUP BY geolocation_zip_code_prefix, norm_city
    ) ranked_cities
    WHERE rn = 1
),

state_mode AS (
    SELECT
        geolocation_zip_code_prefix,
        norm_state AS geolocation_state
    FROM (
        SELECT
            geolocation_zip_code_prefix,
            norm_state,
            ROW_NUMBER() OVER (
                PARTITION BY geolocation_zip_code_prefix
                ORDER BY COUNT(*) DESC, norm_state ASC
            ) AS rn
        FROM cleaned
        GROUP BY geolocation_zip_code_prefix, norm_state
    ) ranked_states
    WHERE rn = 1
)

SELECT
    CAST(ca.geolocation_zip_code_prefix AS VARCHAR) AS geolocation_zip_code_prefix,
    ca.geolocation_lat,
    ca.geolocation_lng,
    CAST(cm.geolocation_city AS VARCHAR) AS geolocation_city,
    CAST(sm.geolocation_state AS VARCHAR) AS geolocation_state,
    ca.n_points,
    CAST(ca.batch_id AS VARCHAR) AS batch_id
FROM coord_agg ca
INNER JOIN city_mode cm
    ON ca.geolocation_zip_code_prefix = cm.geolocation_zip_code_prefix
INNER JOIN state_mode sm
    ON ca.geolocation_zip_code_prefix = sm.geolocation_zip_code_prefix
