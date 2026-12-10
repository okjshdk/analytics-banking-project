
{{ config(materialized='view') }}

with source_data as (

    select *
    from {{ source('bronze', 'bronze_crm_customers') }}

),

-- 01. DATA CLEANING
data_cleaning as (

    select
        crm_customer_id,
        nullif(trim(cif_no), '') as cif_no,
        rm_id,
        nullif(trim(customer_segment), '') as customer_segment,
        nullif(trim(customer_source), '') as customer_source,
        nullif(trim(occupation), '') as occupation,
        monthly_income,
        nullif(trim(marital_status), '') as marital_status,
        nullif(trim(business_industry), '') as business_industry,
        annual_revenue,
        employee_count,
        created_at,
        updated_at,
        _bronze_created_at,
        _batch_id,
        nullif(trim(_source), '') as _source

    from source_data

),

-- 02. DATA STANDARDIZATION
data_standardization as (

    select
        crm_customer_id::uuid as crm_customer_id,
        upper(cif_no)::varchar(50) as cif_no,
        rm_id::uuid as rm_id,

        initcap(lower(customer_segment))::varchar(50) as customer_segment,

        upper(customer_source)::varchar(50) as customer_source,

        initcap(lower(occupation))::varchar(100) as occupation,

        monthly_income::decimal(18,2) as monthly_income,

        upper(marital_status)::varchar(20) as marital_status,

        upper(business_industry)::varchar(50) as business_industry,

        annual_revenue::decimal(20,2) as annual_revenue,
        employee_count::decimal(18,2) as employee_count,

        created_at::timestamp as created_at,
        updated_at::timestamp as updated_at,
        _bronze_created_at::timestamp as _bronze_created_at,
        _batch_id::varchar(100) as _batch_id,
        lower(_source)::varchar(100) as _source

    from data_cleaning

),

-- 03. DATA VALIDATION
data_validation as (

    select
        *,

        concat_ws(
            ', ',

            case
                when crm_customer_id is null
                then 'MISSING_CRM_CUSTOMER_ID'
            end,

            case
                when rm_id is null
                then 'MISSING_RM_ID'
            end,



            case
                when monthly_income < 0
                then 'INVALID_MONTHLY_INCOME'
            end,

        
            case
                when annual_revenue < 0
                then 'INVALID_ANNUAL_REVENUE'
            end,

            case
                when employee_count < 0
                then 'INVALID_EMPLOYEE_COUNT'
            end,

            case
                when updated_at < created_at
                then 'INVALID_CRM_CUSTOMER_AUDIT_DATE'
            end

        ) as error_reason

    from data_standardization

)

-- 04. FINAL OUTPUT
select
    *,
    case
        when error_reason = '' then 'VALID'
        else 'INVALID'
    end as validation_status

from data_validation
