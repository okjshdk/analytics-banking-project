
{{ config(materialized='view') }}

with source_data as (

    select *
    from {{ source('bronze', 'bronze_merchants') }}

),

-- 01. DATA CLEANING
data_cleaning as (

    select
        merchant_id,
        nullif(trim(merchant_name), '') as merchant_name,
        nullif(trim(merchant_category), '') as merchant_category,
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
        merchant_id::uuid as merchant_id,
        initcap(lower(merchant_name))::varchar(255) as merchant_name,
        upper(merchant_category)::varchar(50) as merchant_category,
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
                when merchant_id is null
                then 'MISSING_MERCHANT_ID'
            end,

            case
                when merchant_name is null
                then 'MISSING_MERCHANT_NAME'
            end,

            case
                when updated_at < created_at
                then 'INVALID_MERCHANT_AUDIT_DATE'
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
