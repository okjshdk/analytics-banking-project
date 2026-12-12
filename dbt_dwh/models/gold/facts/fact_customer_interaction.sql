
{{
    config(
        materialized = 'incremental',
        unique_key = 'interaction_id',
        incremental_strategy = 'merge',
        merge_exclude_columns = ['_gold_created_at'],
                indexes = [
            {
                'columns': ['interaction_id'],
                'type': 'btree',
                'unique': true
            },
            {
                'columns': ['date_key'],
                'type': 'btree'
            }
        ]
    )
}}

WITH watermark AS (

    {% if is_incremental() %}

        SELECT COALESCE(
            MAX(_silver_created_at),
            '1900-01-01'::timestamp
        ) AS last_silver_created_at

        FROM {{ this }}

    {% else %}

        SELECT '1900-01-01'::timestamp AS last_silver_created_at

    {% endif %}

),

source_data AS (

    SELECT
        interaction_id,
        customer_id,

        interaction_type,
        interaction_channel,
        interaction_status,
        interaction_datetime,

        created_at,
        updated_at,

         _silver_created_at,
        _batch_id

    FROM {{ ref('silver_customer_interactions') }}

    WHERE _silver_created_at > (
        SELECT last_silver_created_at
        FROM watermark
    )

),


join_dim_sk AS (

    SELECT

        -- Business key
        s.interaction_id,

        -- Dimension keys
        c.customer_key,


        -- Date key
        TO_CHAR(
            s.interaction_datetime::date,
            'YYYYMMDD'
        )::INT AS date_key,

        s.interaction_type,
        s.interaction_channel,
        s.interaction_status,

        s.interaction_datetime,

        -- Source metadata
        s.created_at,
        s.updated_at,
        s._silver_created_at,
        s._batch_id

    FROM source_data s

    LEFT JOIN {{ ref('dim_customer') }} c
        ON s.customer_id = c.customer_id
        AND s.interaction_datetime >= c.effective_from
        AND s.interaction_datetime <= c.effective_to

),

final AS (

    SELECT

        -- Business key
        interaction_id,

        -- Dimension keys
        customer_key,


        -- Date key
        date_key,

        interaction_type,
        interaction_channel,
        interaction_status,

        1 AS interaction_count,

        CASE
            WHEN interaction_status = 'Completed' THEN 1
            ELSE 0
        END AS completed_count,

        CASE
            WHEN interaction_status = 'Cancelled' THEN 1
            ELSE 0
        END AS cancelled_count,

        interaction_datetime,

        -- Source metadata
        created_at,
        updated_at,
        _silver_created_at,
        _batch_id,

        CURRENT_TIMESTAMP AS _gold_created_at,
        CURRENT_TIMESTAMP AS _gold_updated_at

    FROM join_dim_sk

)

SELECT *
FROM final
