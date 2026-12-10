
{{
    config(
        materialized='table',
        schema='gold'
    )
}}

WITH source_data AS (

    SELECT
        merchant_id,
        merchant_name,
        merchant_category,

        created_at,
        updated_at,

        _silver_created_at,
        _batch_id

    FROM {{ ref('silver_merchants') }}

),

final AS (

    SELECT
        -- Surrogate key
        {{ generate_bigint_sk(['merchant_id']) }} AS merchant_key,

        -- Business key
        merchant_id,

        -- Merchant attributes
        merchant_name,
        merchant_category,

        -- Source metadata
        created_at,
        updated_at,
        _silver_created_at,
        _batch_id,

        -- Gold metadata
        CURRENT_TIMESTAMP AS _gold_created_at

    FROM source_data

)

SELECT *
FROM final
