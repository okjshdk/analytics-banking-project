
{{ config(materialized='view') }}

with source_data as (

    select *
    from {{ source('bronze', 'bronze_card_transactions') }}

),

-- 01. DATA CLEANING
data_cleaning as (

    select
        card_transaction_id,
        card_id,
        merchant_id,
        nullif(trim(transaction_type), '') as transaction_type,
        transaction_amount,
        nullif(trim(currency), '') as currency,
        nullif(trim(transaction_status), '') as transaction_status,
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
        card_transaction_id::uuid as card_transaction_id,
        card_id::uuid as card_id,
        merchant_id::uuid as merchant_id,

        initcap(lower(transaction_type))::varchar(50) as transaction_type,

        transaction_amount::decimal(18,2) as transaction_amount,

        upper(currency)::varchar(3) as currency,

        upper(transaction_status)::varchar(20) as transaction_status,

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
                when card_transaction_id is null
                then 'MISSING_CARD_TRANSACTION_ID'
            end,

            case
                when card_id is null
                then 'MISSING_CARD_ID'
            end,

            case
                when merchant_id is null
                then 'MISSING_MERCHANT_ID'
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
