{{ config(materialized='view') }}

with source_data as (

    select *
    from {{ source('bronze', 'bronze_branches') }}

),

-- 01. DATA CLEANING
data_cleaning as (

    select
        branch_id,
        nullif(trim(branch_code), '') as branch_code,
        nullif(trim(branch_name), '') as branch_name,
        nullif(trim(city), '') as city,
        nullif(trim(country), '') as country,
        nullif(trim(branch_status), '') as branch_status,
        opened_at,
        closed_at,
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
        branch_id::uuid as branch_id,
        upper(branch_code)::varchar(20) as branch_code,
        branch_name::varchar(255) as branch_name,
        city::varchar(100) as city,

        case
            when lower(country) in ('viet nam', 'vietnam', 'vn')
                then 'Viet Nam'
            else country
        end::varchar(100) as country,

        upper(branch_status)::varchar(20) as branch_status,
        opened_at::timestamp as opened_at,
        closed_at::timestamp as closed_at,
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
                when branch_id is null
                then 'MISSING_BRANCH_ID'
            end,

            case
                when branch_code is null
                then 'MISSING_BRANCH_CODE'
            end,

            case
                when branch_name is null
                then 'MISSING_BRANCH_NAME'
            end,


            case
                when country is null
                then 'MISSING_COUNTRY'
            end,

            case
                when closed_at < opened_at
                then 'INVALID_BRANCH_DATE'
            end

        ) as error_reason

    from data_standardization

)

select
    *,
    case
        when error_reason = '' then 'VALID'
        else 'INVALID'
    end as validation_status

from data_validation