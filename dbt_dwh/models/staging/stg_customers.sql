
{{ config(materialized='view') }}

with source_data as (

    select *
    from {{ source('bronze', 'bronze_customers') }}

),

-- 01. DATA CLEANING
data_cleaning as (

    select
        customer_id,
        nullif(trim(cif_no), '') as cif_no,
        nullif(trim(customer_type), '') as customer_type,
        nullif(trim(customer_status), '') as customer_status,
        nullif(trim(phone_number), '') as phone_number,
        nullif(trim(email), '') as email,
        nullif(trim(city), '') as city,
        nullif(trim(country), '') as country,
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
        customer_id::uuid as customer_id,
        upper(cif_no)::varchar(50) as cif_no,

        initcap(lower(customer_type))::varchar(50) as customer_type,
        upper(customer_status)::varchar(20) as customer_status,

        phone_number::varchar(30) as phone_number,
        lower(email)::varchar(255) as email,

        initcap(lower(city))::varchar(100) as city,

        case
            when lower(country) in ('viet nam', 'vietnam', 'vn')
                then 'Viet Nam'
            else initcap(lower(country))
        end::varchar(100) as country,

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
                when customer_id is null
                then 'MISSING_CUSTOMER_ID'
            end,

            case
                when email is not null
                  and email not like '%_@_%._%'
                then 'INVALID_EMAIL'
            end,

            case
                when updated_at < created_at
                then 'INVALID_CUSTOMER_AUDIT_DATE'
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
