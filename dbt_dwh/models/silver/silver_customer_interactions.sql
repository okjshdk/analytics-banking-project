
{{
    config(
        materialized='incremental',
        unique_key='interaction_id',
        incremental_strategy='merge'
    )
}}

-- =====================================================
-- 01. INCREMENTAL DATA EXTRACTION
-- =====================================================

with source_data as (

    select
        interaction_id,
        crm_customer_id,
        interaction_type,
        interaction_channel,
        interaction_status,
        interaction_datetime,
        notes,
        created_at,
        updated_at,
        _bronze_created_at,
        _batch_id,
        _source

    from {{ ref('stg_customer_interactions') }}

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

-- =====================================================
-- 02. DATA DEDUPLICATION
-- =====================================================

data_deduplication as (

    select *
    from (

        select
            *,

            row_number() over (
                partition by interaction_id
                order by
                    updated_at desc nulls last,
                    _bronze_created_at desc nulls last
            ) as row_num

        from source_data

    ) ranked

    where row_num = 1

),

-- =====================================================
-- 03. CUSTOMER MAPPING
-- =====================================================

customer_mapping as (

    select
        crm_customer_id,
        customer_id,
        cif_no

    from {{ ref('silver_customer_mapping') }}

),

-- =====================================================
-- 04. FINAL DATA
-- =====================================================

final as (

    select
        i.interaction_id,
        i.crm_customer_id,
        cm.customer_id,
        cm.cif_no,
        i.interaction_type,
        i.interaction_channel,
        i.interaction_status,
        i.interaction_datetime,
        i.notes,
        i.created_at,
        i.updated_at,
        i._bronze_created_at,
        CURRENT_TIMESTAMP as _silver_created_at,
        i._batch_id,
        i._source

    from data_deduplication i

    left join customer_mapping cm
        on i.crm_customer_id = cm.crm_customer_id

)

select *
from final
