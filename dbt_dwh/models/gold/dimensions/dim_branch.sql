
{{
    config(
        materialized='incremental',
        incremental_strategy='append',

        pre_hook=[
            "{% if is_incremental() %}

                -- 1. SCD Type 2: Close old version
                UPDATE {{ this }} t
                SET
                    effective_to = CURRENT_TIMESTAMP,
                    is_current = false,
                    _gold_updated_at = CURRENT_TIMESTAMP
                FROM {{ ref('silver_branches') }} s
                WHERE
                    s.branch_id = t.branch_id
                    AND s._silver_created_at > (
                        SELECT COALESCE(
                            MAX(_silver_created_at),
                            '1900-01-01'::timestamp
                        )
                        FROM {{ this }}
                    )
                    AND s.hash_scd2 IS DISTINCT FROM t.hash_scd2
                    AND t.is_current = true;

                -- 2. SCD Type 1: Update unchanged SCD2 records
                UPDATE {{ this }} t
                SET
                    branch_code = s.branch_code,
                    branch_name = s.branch_name,
                    opened_at = s.opened_at,
                    closed_at = s.closed_at,
                    created_at = s.created_at,
                    updated_at = s.updated_at,
                    _silver_created_at = s._silver_created_at,
                    _batch_id = s._batch_id,
                    _gold_updated_at = CURRENT_TIMESTAMP
                FROM {{ ref('silver_branches') }} s
                WHERE
                    s.branch_id = t.branch_id
                    AND s._silver_created_at > (
                        SELECT COALESCE(
                            MAX(_silver_created_at),
                            '1900-01-01'::timestamp
                        )
                        FROM {{ this }}
                    )
                    AND s.hash_scd2 IS NOT DISTINCT FROM t.hash_scd2
                    AND t.is_current = true;

            {% endif %}"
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
        branch_id,
        branch_code,
        branch_name,
        city,
        country,
        branch_status,
        opened_at,
        closed_at,
        created_at,
        updated_at,
        hash_scd2,
        _silver_created_at,
        _batch_id

    FROM {{ ref('silver_branches') }}

    WHERE _silver_created_at > (
        SELECT last_silver_created_at
        FROM watermark
    )

),

changed_data AS (

    SELECT s.*

    FROM source_data s

    {% if is_incremental() %}

        LEFT JOIN {{ this }} t
            ON s.branch_id = t.branch_id
            AND t.is_current = true

        WHERE
            t.branch_id IS NULL
            OR s.hash_scd2 IS DISTINCT FROM t.hash_scd2

    {% endif %}

),

-- Step 1: Generate effective_from
final_data_base AS (

    SELECT
        branch_id,
        branch_code,
        branch_name,

        city,
        country,

        branch_status,
        opened_at,

        COALESCE(
            closed_at,
            '9999-12-31'::timestamp
        ) AS closed_at,

        hash_scd2,

        -- Stable version timestamp
        {% if is_incremental() %}

            CURRENT_TIMESTAMP as effective_from,

        {% else %}

            created_at as effective_from,

        {% endif %}

        '9999-12-31'::timestamp AS effective_to,
        true AS is_current,

        created_at,
        updated_at,
        _silver_created_at,
        _batch_id,

        CURRENT_TIMESTAMP AS _gold_created_at,
        CURRENT_TIMESTAMP AS _gold_updated_at

    FROM changed_data

),

-- Step 2: Generate BIGINT surrogate key
final_data AS (

    SELECT
        {{ generate_bigint_sk([
            'branch_id',
            'effective_from'
        ]) }} AS branch_key,

        *

    FROM final_data_base

)

SELECT *
FROM final_data
