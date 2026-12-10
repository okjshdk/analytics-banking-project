
{{
    config(
        materialized='incremental',
        unique_key='rm_id',
        incremental_strategy='merge'
    )
}}

-- 01. INCREMENTAL DATA EXTRACTION
with source_data as (

    select
        rm_id,
        employee_code,
        full_name,
        department,
        email,
        phone,
        created_at,
        updated_at,
        _bronze_created_at,
        _batch_id,
        _source

    from {{ ref('stg_relationship_managers') }}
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
                partition by rm_id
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
        rm_id,
        employee_code,
        full_name,
        department,
        email,
        phone,
        created_at,
        updated_at,
        _bronze_created_at,
        MD5(
            COALESCE(department, '')
        ) AS hash_scd2,
        CURRENT_TIMESTAMP as _silver_created_at,
        _batch_id,
        _source

    from data_deduplication

)

select *
from final
