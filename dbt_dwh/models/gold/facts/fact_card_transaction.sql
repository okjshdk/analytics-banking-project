
{{
    config(
        materialized = 'incremental',
        unique_key = 'card_transaction_id',
        incremental_strategy = 'merge',
        merge_exclude_columns = ['_gold_created_at'],
                indexes = [
            {
                'columns': ['card_transaction_id'],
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
        card_transaction_id,
        reference_number,

        card_id,
        merchant_id,

        transaction_type,
        transaction_status,

        transaction_amount,
        currency,

        transaction_datetime,
        created_at,
        updated_at,

        _silver_created_at,
        _batch_id

    FROM {{ ref('silver_card_transactions') }}

    WHERE _silver_created_at > (
        SELECT last_silver_created_at
        FROM watermark
    )

),

exchange_rates AS (

    SELECT
        from_currency,
        exchange_rate

    FROM {{ ref('silver_exchange_rates') }}

    WHERE to_currency = 'VND'

),

join_dim_sk AS (

    SELECT

        -- Business key
        s.card_transaction_id,
        s.reference_number,

        -- Dimension keys
        d.card_key,
        m.merchant_key,
        a.account_key,
        c.customer_key,
        b.branch_key,

        -- Currency
        s.currency AS currency_code,

        -- Date key
        TO_CHAR(
            s.transaction_datetime::date,
            'YYYYMMDD'
        )::INT AS date_key,

        -- Transaction attributes
        s.transaction_type,
        s.transaction_status,
        s.transaction_amount,

        -- Exchange rate to VND
        CASE
            WHEN s.currency = 'VND' THEN 1.0
            ELSE er.exchange_rate
        END AS exchange_rate_to_vnd,

        -- Transaction amount converted to VND
        CASE
            WHEN s.currency = 'VND'
                THEN s.transaction_amount
            ELSE s.transaction_amount * er.exchange_rate
        END AS transaction_amount_vnd,

        s.transaction_datetime,

        -- Source metadata
        s.created_at,
        s.updated_at,
        s._silver_created_at,
        s._batch_id

    FROM source_data s

    LEFT JOIN {{ ref('dim_card') }} d
        ON s.card_id = d.card_id
        AND s.transaction_datetime >= d.effective_from
        AND s.transaction_datetime <= d.effective_to
    
    LEFT JOIN {{ ref('dim_merchant') }} m
        ON s.merchant_id = m.merchant_id

    LEFT JOIN {{ ref('dim_account') }} a
        ON d.account_id = a.account_id
        AND s.transaction_datetime >= a.effective_from
        AND s.transaction_datetime <= a.effective_to

    LEFT JOIN {{ ref('dim_customer') }} c
        ON a.customer_id = c.customer_id
        AND s.transaction_datetime >= c.effective_from
        AND s.transaction_datetime <= c.effective_to

    LEFT JOIN {{ ref('dim_branch') }} b
        ON a.branch_id = b.branch_id
        AND s.transaction_datetime >= b.effective_from
        AND s.transaction_datetime <= b.effective_to

    LEFT JOIN exchange_rates er
        ON s.currency = er.from_currency

),

final AS (

    SELECT

        card_transaction_id,
        reference_number,

        card_key,
        merchant_key,
        account_key,
        customer_key,
        branch_key,

        currency_code,
        date_key,

        transaction_type,
        transaction_status,

        1 AS transaction_count,
        transaction_amount,
        exchange_rate_to_vnd,
        transaction_amount_vnd,

        transaction_datetime,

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

