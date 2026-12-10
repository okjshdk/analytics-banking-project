
{{ config(materialized='view') }}

with source_data as (

    select *
    from {{ source('bronze', 'bronze_accounts') }}

),

-- 01. DATA CLEANING
data_cleaning as (

    select
        branch_id,
        customer_id,
        account_id,
        nullif(trim(account_number), '') as account_number,
        nullif(trim(account_type), '') as account_type,
        nullif(trim(account_status), '') as account_status,
        balance,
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
        account_id::uuid as account_id,
        customer_id::uuid as customer_id,
        branch_id::uuid as branch_id,

        upper(account_number)::varchar(50) as account_number,
        initcap(lower(account_type))::varchar(50) as account_type,
        upper(account_status)::varchar(20) as account_status,

        balance::decimal(18,2) as balance,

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
                when account_id is null
                then 'MISSING_ACCOUNT_ID'
            end,

            case
                when customer_id is null
                then 'MISSING_CUSTOMER_ID'
            end,

            case
                when branch_id is null
                then 'MISSING_BRANCH_ID'
            end,

            case
                when account_number is null
                then 'MISSING_ACCOUNT_NUMBER'
            end,

            case
                when balance is null
                then 'MISSING_BALANCE'
            end,

            case
                when balance < 0
                then 'INVALID_ACCOUNT_BALANCE'
            end,

            case
                when closed_at < opened_at
                then 'INVALID_ACCOUNT_DATE'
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
