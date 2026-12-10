
{{ config(materialized='view') }}

with source_data as (

    select *
    from {{ source('bronze', 'bronze_individual_customer') }}

),

-- 01. DATA CLEANING
data_cleaning as (

    select
        customer_id,
        nullif(trim(full_name), '') as full_name,
        date_of_birth,
        nullif(trim(gender), '') as gender,
        nullif(trim(national_id), '') as national_id,
        nullif(trim(nationality), '') as nationality,
        nullif(trim(occupation), '') as occupation,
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
        initcap(lower(full_name))::varchar(255) as full_name,
        date_of_birth::date as date_of_birth,

        initcap(lower(gender))::varchar(20) as gender,

        national_id::varchar(50) as national_id,

        case
            when lower(nationality) = 'south korean'
                then 'South Korean'
            else initcap(lower(nationality))
        end::varchar(100) as nationality,

        initcap(lower(occupation))::varchar(100) as occupation,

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
                when full_name is null
                then 'MISSING_FULL_NAME'
            end,

            case
                when date_of_birth is null
                then 'MISSING_DATE_OF_BIRTH'
            end,

            case
                when date_of_birth > current_date
                then 'INVALID_DATE_OF_BIRTH'
            end,

            case
                when national_id is null
                then 'MISSING_NATIONAL_ID'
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
