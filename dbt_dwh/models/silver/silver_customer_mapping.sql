
{{
    config(
        materialized='table'
    )
}}

-- =====================================================
-- 01. CUSTOMER SOURCE
-- =====================================================

with customer_ranked as (

    select
        customer_id,
        cif_no,

        row_number() over (
            partition by cif_no
            order by
                updated_at desc nulls last,
                _bronze_created_at desc nulls last
        ) as rn

    from {{ ref('stg_customers') }}

    where validation_status = 'VALID'
      and customer_id is not null
      and cif_no is not null

),

customer as (

    select
        customer_id,
        cif_no

    from customer_ranked
    where rn = 1

),

-- =====================================================
-- 02. CRM CUSTOMER SOURCE
-- =====================================================

crm_customer_ranked as (

    select
        crm_customer_id,
        cif_no,

        row_number() over (
            partition by cif_no
            order by
                updated_at desc nulls last
        ) as rn

    from {{ ref('stg_crm_customers') }}

    where crm_customer_id is not null
      and cif_no is not null

),

crm_customer as (

    select
        crm_customer_id,
        cif_no

    from crm_customer_ranked
    where rn = 1

)

-- =====================================================
-- 03. CUSTOMER MAPPING
-- =====================================================

select
    c.cif_no,
    c.customer_id,
    crm.crm_customer_id

from customer c

inner join crm_customer crm
    on c.cif_no = crm.cif_no
