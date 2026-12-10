
{{
    config(
        materialized='incremental',
        unique_key='exchange_rate_id',
        incremental_strategy='merge'
    )
}}

-- 01. INCREMENTAL DATA EXTRACTION
with source_data as (

    select
        exchange_rate_id,
        from_currency,
        to_currency,
        exchange_rate,
        effective_date,
        created_at,
        updated_at,
        _bronze_created_at,
        _batch_id,
        _source

    from {{ ref('stg_exchange_rates') }}
    where validation_status = 'VALID'

    {% if is_incremental() %}

        and _bronze_created_at > (
            select coalesce(
                max(_bronze_created_at),
                '1900-01-01'::timestamp
            )
            from {{ this }}
        )

    {% endif %}

),

-- 02. DATA DEDUPLICATION
data_deduplication as (

    select *
    from (

        select
            *,

            row_number() over (
                partition by exchange_rate_id
                order by
                    updated_at desc nulls last,
                    _bronze_created_at desc nulls last
            ) as row_num

        from source_data

    ) ranked

    where row_num = 1

),

-- 03. FINAL DATA
final as (

    select
        exchange_rate_id,
        from_currency,
        to_currency,
        exchange_rate,
        effective_date,
        created_at,
        updated_at,
        _bronze_created_at,
        CURRENT_TIMESTAMP as _silver_created_at,
        _batch_id,
        _source

    from data_deduplication

)

select *
from final
