
{{ config(materialized='view') }}

with source_data as (

    select *
    from {{ source('bronze', 'bronze_currencies') }}

),

-- 01. DATA CLEANING
data_cleaning as (

    select
        nullif(trim(currency_code), '') as currency_code,
        nullif(trim(currency_name), '') as currency_name,
        nullif(trim(currency_symbol), '') as currency_symbol,
        decimal_places,
        nullif(trim(currency_status), '') as currency_status,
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
        upper(currency_code)::varchar(3) as currency_code,
        initcap(lower(currency_name))::varchar(100) as currency_name,
        currency_symbol::varchar(10) as currency_symbol,
        decimal_places::int as decimal_places,
        upper(currency_status)::varchar(20) as currency_status,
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
                when currency_code is null
                then 'MISSING_CURRENCY_CODE'
            end,

            case
                when currency_code is not null
                  and length(currency_code) != 3
                then 'INVALID_CURRENCY_CODE'
            end,

            case
                when currency_name is null
                then 'MISSING_CURRENCY_NAME'
            end,

            case
                when decimal_places is null
                then 'MISSING_DECIMAL_PLACES'
            end,

            case
                when decimal_places < 0
                then 'INVALID_DECIMAL_PLACES'
            end,

            case
                when updated_at < created_at
                then 'INVALID_CURRENCY_AUDIT_DATE'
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
