
{{ config(materialized='view') }}

with source_data as (

    select *
    from {{ source('bronze', 'bronze_cards') }}

),

-- 01. DATA CLEANING
data_cleaning as (

    select
        card_id,
        account_id,
        nullif(trim(card_number), '') as card_number,
        nullif(trim(card_type), '') as card_type,
        nullif(trim(card_status), '') as card_status,
        issued_at,
        expiry_date,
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
        card_id::uuid as card_id,
        account_id::uuid as account_id,
        card_number::varchar(50) as card_number,
        initcap(lower(card_type))::varchar(20) as card_type,
        initcap(lower(card_status))::varchar(20) as card_status,
        issued_at::date as issued_at,
        expiry_date::date as expiry_date,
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
                when card_id is null
                then 'MISSING_CARD_ID'
            end,

            case
                when account_id is null
                then 'MISSING_ACCOUNT_ID'
            end,

            case
                when card_number is null
                then 'MISSING_CARD_NUMBER'
            end,


            case
                when issued_at is null
                then 'MISSING_ISSUED_AT'
            end,

            case
                when expiry_date is null
                then 'MISSING_EXPIRY_DATE'
            end,

            case
                when expiry_date < issued_at
                then 'INVALID_CARD_DATE'
            end,

            case
                when updated_at < created_at
                then 'INVALID_CARD_AUDIT_DATE'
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
