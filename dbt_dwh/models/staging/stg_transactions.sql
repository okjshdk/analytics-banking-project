
{{ config(materialized='view') }}

with source_data as (

    select *
    from {{ source('bronze', 'bronze_transactions') }}

),

-- 01. DATA CLEANING
data_cleaning as (

    select
        transaction_id,
        account_id,
        nullif(trim(transaction_type), '') as transaction_type,
        transaction_amount,
        nullif(trim(currency), '') as currency,
        nullif(trim(transaction_status), '') as transaction_status,
        nullif(trim(description), '') as description,
        nullif(trim(reference_number), '') as reference_number,
        transaction_datetime,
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
        transaction_id::uuid as transaction_id,
        account_id::uuid as account_id,

        initcap(lower(transaction_type))::varchar(50) as transaction_type,

        transaction_amount::decimal(18,2) as transaction_amount,

        upper(currency)::varchar(3) as currency,

        upper(transaction_status)::varchar(20) as transaction_status,

        description::text as description,
        upper(reference_number)::varchar(100) as reference_number,

        transaction_datetime::timestamp as transaction_datetime,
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
                when transaction_id is null
                then 'MISSING_TRANSACTION_ID'
            end,

            case
                when account_id is null
                then 'MISSING_ACCOUNT_ID'
            end,

            case
                when transaction_amount is null
                then 'MISSING_TRANSACTION_AMOUNT'
            end,

            case
                when transaction_amount <= 0
                then 'INVALID_TRANSACTION_AMOUNT'
            end,

            case
                when currency is null
                then 'MISSING_CURRENCY'
            end,

            case
                when currency is not null
                  and length(currency) != 3
                then 'INVALID_CURRENCY'
            end,

            case
                when transaction_datetime is null
                then 'MISSING_TRANSACTION_DATETIME'
            end,

            case
                when updated_at < created_at
                then 'INVALID_TRANSACTION_AUDIT_DATE'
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
