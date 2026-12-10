
{{
    config(
        materialized='table',
        schema='gold'
    )
}}

WITH source_data AS (

    SELECT
        currency_code,
        currency_name,
        currency_symbol,
        decimal_places,
        currency_status,

        created_at,
        updated_at,

        _silver_created_at,
        _batch_id

    FROM {{ ref('silver_currencies') }}

),

final AS (

    SELECT
        -- Natural key
        currency_code,

        -- Currency attributes
        currency_name,
        currency_symbol,

        CASE currency_code
            WHEN 'AUD' THEN 36
            WHEN 'CNY' THEN 156
            WHEN 'EUR' THEN 978
            WHEN 'GBP' THEN 826
            WHEN 'JPY' THEN 392
            WHEN 'KRW' THEN 410
            WHEN 'SGD' THEN 702
            WHEN 'THB' THEN 764
            WHEN 'USD' THEN 840
            WHEN 'VND' THEN 704
        END AS currency_numeric_code,

        -- Currency classification
        'FIAT' AS currency_type,

        CASE currency_code
            WHEN 'AUD' THEN 'OCEANIA'
            WHEN 'CNY' THEN 'ASIA'
            WHEN 'EUR' THEN 'EUROPE'
            WHEN 'GBP' THEN 'EUROPE'
            WHEN 'JPY' THEN 'ASIA'
            WHEN 'KRW' THEN 'ASIA'
            WHEN 'SGD' THEN 'ASIA'
            WHEN 'THB' THEN 'ASIA'
            WHEN 'USD' THEN 'NORTH_AMERICA'
            WHEN 'VND' THEN 'ASIA'
        END AS currency_region,

        -- Financial properties
        decimal_places,

        CASE
            WHEN decimal_places = 0 THEN TRUE
            ELSE FALSE
        END AS is_zero_decimal,

        -- Status
        currency_status,

        CASE
            WHEN currency_status = 'ACTIVE' THEN TRUE
            ELSE FALSE
        END AS is_active,

        -- Source metadata
        created_at,
        updated_at,
        _silver_created_at,
        _batch_id,

        -- Gold metadata
        CURRENT_TIMESTAMP AS _gold_created_at,
        CURRENT_TIMESTAMP AS _gold_updated_at

    FROM source_data

)

SELECT *
FROM final
