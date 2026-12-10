
{{
    config(
        materialized='incremental',
        unique_key='account_id',
        incremental_strategy='merge'
    )
}}

-- 01. INCREMENTAL DATA EXTRACTION
with source_data as (

    select
        account_id,
        customer_id,
        account_number,
        account_type,
        account_status,
        balance,
        branch_id,
        opened_at,
        closed_at,
        created_at,
        updated_at,
        _bronze_created_at,
        _batch_id,
        _source

    from {{ ref('stg_accounts') }}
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
                partition by account_id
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
        account_id,
        customer_id,
        account_number,
        account_type,
        account_status,
        balance,
        branch_id,
        opened_at,
        closed_at,
        created_at,
        updated_at,
        MD5(
            COALESCE(account_type, '') || '|' ||
            COALESCE(account_status, '')
        ) AS hash_scd2,
        _bronze_created_at,
        CURRENT_TIMESTAMP as _silver_created_at,
        _batch_id,
        _source

    from data_deduplication

)

select *
from final
