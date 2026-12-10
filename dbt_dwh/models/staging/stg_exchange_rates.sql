
{{ config(materialized='view') }}

with source_data as (

    select *
    from {{ source('bronze', 'bronze_exchange_rates') }}

),

-- 01. DATA CLEANING
data_cleaning as (

    select
        exchange_rate_id,
        nullif(trim(from_currency), '') as from_currency,
        nullif(trim(to_currency), '') as to_currency,
        exchange_rate,
        effective_date,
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
        exchange_rate_id::uuid as exchange_rate_id,
        upper(from_currency)::varchar(3) as from_currency,
        upper(to_currency)::varchar(3) as to_currency,
        exchange_rate::decimal(20,8) as exchange_rate,
        effective_date::timestamp as effective_date,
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
                when exchange_rate_id is null
                then 'MISSING_EXCHANGE_RATE_ID'
            end,

            case
                when from_currency is null
                then 'MISSING_FROM_CURRENCY'
            end,

            case
                when to_currency is null
                then 'MISSING_TO_CURRENCY'
            end,

            case
                when from_currency is not null
                  and to_currency is not null
                  and from_currency = to_currency
                then 'INVALID_CURRENCY_PAIR'
            end,

            case
                when exchange_rate is null
                then 'MISSING_EXCHANGE_RATE'
            end,

            case
                when exchange_rate <= 0
                then 'INVALID_EXCHANGE_RATE'
            end,

            case
                when effective_date is null
                then 'MISSING_EFFECTIVE_DATE'
            end,

            case
                when updated_at < created_at
                then 'INVALID_EXCHANGE_RATE_AUDIT_DATE'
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
