
{{
    config(
        materialized='incremental',
        unique_key='customer_id',
        incremental_strategy='merge'
    )
}}

{% if is_incremental() %}

with watermark as (

    select
        coalesce(
            max(_bronze_created_at),
            '1900-01-01'::timestamp
        ) as last_bronze_created_at

    from {{ this }}

),

{% else %}

with watermark as (

    select '1900-01-01'::timestamp as last_bronze_created_at

),

{% endif %}

-- =====================================================
-- 01. INCREMENTAL CUSTOMER MAPPING
-- =====================================================


customer_mapping_ranked as (

    select
        customer_id,
        cif_no,
        _bronze_created_at,

        row_number() over (
            partition by customer_id
            order by
                updated_at desc nulls last,
                _bronze_created_at desc nulls last
        ) as rn

    from {{ ref('stg_customers') }}

    where validation_status = 'VALID'
      and customer_id is not null
      and cif_no is not null

      and _bronze_created_at > (
          select last_bronze_created_at
          from watermark
      )

),

customer_mapping as (

    select
        customer_id,
        cif_no,
        _bronze_created_at

    from customer_mapping_ranked

    where rn = 1

)

select *
from customer_mapping
