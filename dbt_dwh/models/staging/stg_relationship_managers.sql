
{{ config(materialized='view') }}

with source_data as (

    select *
    from {{ source('bronze', 'bronze_relationship_managers') }}

),

-- 01. DATA CLEANING
data_cleaning as (

    select
        rm_id,
        nullif(trim(employee_code), '') as employee_code,
        nullif(trim(full_name), '') as full_name,
        nullif(trim(department), '') as department,
        nullif(trim(email), '') as email,
        nullif(trim(phone), '') as phone,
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
        rm_id::uuid as rm_id,

        upper(employee_code)::varchar(50) as employee_code,

        initcap(lower(full_name))::varchar(255) as full_name,

        upper(department)::varchar(50) as department,

        lower(email)::varchar(255) as email,

        phone::varchar(30) as phone,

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
                when rm_id is null
                then 'MISSING_RM_ID'
            end,

            case
                when employee_code is null
                then 'MISSING_EMPLOYEE_CODE'
            end,

            case
                when full_name is null
                then 'MISSING_FULL_NAME'
            end,

            case
                when email is not null
                  and email not like '%_@_%._%'
                then 'INVALID_EMAIL'
            end,

            case
                when updated_at < created_at
                then 'INVALID_RM_AUDIT_DATE'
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
