
{{
    config(
        materialized='incremental',
        unique_key='customer_id',
        incremental_strategy='merge'
    )
}}

-- =====================================================
-- 01. GLOBAL WATERMARK
-- =====================================================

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
-- 02. EXTRACT NEW DATA FROM 4 SOURCES
-- =====================================================

customer_new as (

    select *
    from {{ ref('stg_customers') }}

    where validation_status = 'VALID'
      and customer_id is not null
      and _bronze_created_at > (
          select last_bronze_created_at
          from watermark
      )

),

individual_new as (

    select *
    from {{ ref('stg_individual_customer') }}

    where validation_status = 'VALID'
      and customer_id is not null
      and _bronze_created_at > (
          select last_bronze_created_at
          from watermark
      )

),

corporate_new as (

    select *
    from {{ ref('stg_corporate_customer') }}

    where validation_status = 'VALID'
      and customer_id is not null
      and _bronze_created_at > (
          select last_bronze_created_at
          from watermark
      )

),

crm_new as (

    select *
    from {{ ref('stg_crm_customers') }}

    where validation_status = 'VALID'
      and cif_no is not null
      and _bronze_created_at > (
          select last_bronze_created_at
          from watermark
      )

),

-- =====================================================
-- 03. DEDUPLICATE EACH SOURCE INDEPENDENTLY
-- =====================================================

customer_deduplication as (

    select *
    from (

        select
            *,
            row_number() over (
                partition by customer_id
                order by
                    updated_at desc nulls last,
                    _bronze_created_at desc nulls last
            ) as rn

        from customer_new

    ) t

    where rn = 1

),

individual_deduplication as (

    select *
    from (

        select
            *,
            row_number() over (
                partition by customer_id
                order by
                    updated_at desc nulls last,
                    _bronze_created_at desc nulls last
            ) as rn

        from individual_new

    ) t

    where rn = 1

),

corporate_deduplication as (

    select *
    from (

        select
            *,
            row_number() over (
                partition by customer_id
                order by
                    updated_at desc nulls last,
                    _bronze_created_at desc nulls last
            ) as rn

        from corporate_new

    ) t

    where rn = 1

),

crm_deduplication as (

    select *
    from (

        select
            *,
            row_number() over (
                partition by cif_no
                order by
                    updated_at desc nulls last,
                    _bronze_created_at desc nulls last
            ) as rn

        from crm_new

    ) t

    where rn = 1

),

-- =====================================================
-- 04. IDENTIFY CHANGED CUSTOMERS
-- =====================================================

changed_customers as (

    select customer_id
    from customer_deduplication

    union

    select customer_id
    from individual_deduplication

    union

    select customer_id
    from corporate_deduplication

    union

    select m.customer_id
    from crm_deduplication crm

    inner join {{ ref('silver_customer_mapping') }} m
        on crm.cif_no = m.cif_no

),

-- =====================================================
-- 05. HORIZONTAL DATA INTEGRATION
-- JOIN ONLY NEW DEDUPLICATED DATA
-- =====================================================

customer_integration as (

    select
        changed.customer_id,

        coalesce(c.cif_no, m.cif_no
            {% if is_incremental() %}, old.cif_no{% endif %}
        ) as cif_no,

        {% if is_incremental() %}
        coalesce(c.customer_type, old.customer_type) as customer_type,
        coalesce(c.customer_status, old.customer_status) as customer_status,
        coalesce(c.phone_number, old.phone_number) as phone_number,
        coalesce(c.email, old.email) as email,
        coalesce(c.city, old.city) as city,
        coalesce(c.country, old.country) as country,

        coalesce(i.full_name, old.full_name) as full_name,
        coalesce(i.date_of_birth, old.date_of_birth) as date_of_birth,
        coalesce(i.gender, old.gender) as gender,
        coalesce(i.national_id, old.national_id) as national_id,
        coalesce(i.nationality, old.nationality) as nationality,
        coalesce(i.occupation, old.individual_occupation) as individual_occupation,

        coalesce(co.company_name, old.company_name) as company_name,
        coalesce(co.tax_id, old.tax_id) as tax_id,
        coalesce(co.registration_no, old.registration_no) as registration_no,
        coalesce(co.legal_representative, old.legal_representative) as legal_representative,
        coalesce(co.business_type, old.business_type) as business_type,
        coalesce(co.established_date, old.established_date) as established_date,

        coalesce(crm.rm_id, old.rm_id) as rm_id,
        coalesce(crm.customer_segment, old.customer_segment) as customer_segment,
        coalesce(crm.customer_source, old.customer_source) as customer_source,
        coalesce(crm.monthly_income, old.monthly_income) as monthly_income,
        coalesce(crm.marital_status, old.marital_status) as marital_status,
        coalesce(crm.business_industry, old.business_industry) as business_industry,
        coalesce(crm.annual_revenue, old.annual_revenue) as annual_revenue,
        coalesce(crm.employee_count, old.employee_count) as employee_count,

        coalesce(c.created_at, old.created_at) as created_at,
        coalesce(c.updated_at, old.updated_at) as updated_at,

        {% else %}

        c.customer_type,
        c.customer_status,
        c.phone_number,
        c.email,
        c.city,
        c.country,

        i.full_name,
        i.date_of_birth,
        i.gender,
        i.national_id,
        i.nationality,
        i.occupation as individual_occupation,

        co.company_name,
        co.tax_id,
        co.registration_no,
        co.legal_representative,
        co.business_type,
        co.established_date,

        crm.rm_id,
        crm.customer_segment,
        crm.customer_source,
        crm.monthly_income,
        crm.marital_status,
        crm.business_industry,
        crm.annual_revenue,
        crm.employee_count,

        c.created_at,
        c.updated_at,

        {% endif %}

        greatest(
            coalesce(c._bronze_created_at, '1900-01-01'::timestamp),
            coalesce(i._bronze_created_at, '1900-01-01'::timestamp),
            coalesce(co._bronze_created_at, '1900-01-01'::timestamp),
            coalesce(crm._bronze_created_at, '1900-01-01'::timestamp)
        ) as _bronze_created_at,

        {% if is_incremental() %}
        coalesce(c._batch_id, old._batch_id) as _batch_id,
        coalesce(c._source, old._source) as _source

        {% else %}
        c._batch_id,
        c._source
        {% endif %}

    from changed_customers changed

    {% if is_incremental() %}
    left join {{ this }} old
        on changed.customer_id = old.customer_id
    {% endif %}

    left join customer_deduplication c
        on changed.customer_id = c.customer_id

    left join individual_deduplication i
        on changed.customer_id = i.customer_id

    left join corporate_deduplication co
        on changed.customer_id = co.customer_id

    left join {{ ref('silver_customer_mapping') }} m
        on changed.customer_id = m.customer_id

    left join crm_deduplication crm
        on coalesce(c.cif_no, m.cif_no
            {% if is_incremental() %}, old.cif_no{% endif %}
        ) = crm.cif_no

),

-- =====================================================
-- 06. FINAL
-- =====================================================

final as (

    select
        *,
        current_timestamp as _silver_created_at,
        MD5(
            COALESCE(individual_occupation, '') || '|' ||
            COALESCE(business_industry, '') || '|' ||
            COALESCE(city, '') || '|' ||
            COALESCE(country, '') || '|' ||
            COALESCE(customer_segment, '')
        ) AS hash_scd2

    from customer_integration

)

select *
from final
