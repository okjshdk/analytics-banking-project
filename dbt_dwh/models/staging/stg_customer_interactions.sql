
{{ config(materialized='view') }}

with source_data as (

    select *
    from {{ source('bronze', 'bronze_customer_interactions') }}

),

-- 01. DATA CLEANING
data_cleaning as (

    select
        interaction_id,
        crm_customer_id,
        nullif(trim(interaction_type), '') as interaction_type,
        nullif(trim(interaction_channel), '') as interaction_channel,
        nullif(trim(interaction_status), '') as interaction_status,
        interaction_datetime,
        nullif(trim(notes), '') as notes,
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
        interaction_id::uuid as interaction_id,
        crm_customer_id::uuid as crm_customer_id,

        initcap(lower(interaction_type))::varchar(50) as interaction_type,

        initcap(lower(interaction_channel))::varchar(50) as interaction_channel,

        initcap(lower(interaction_status))::varchar(50) as interaction_status,

        interaction_datetime::timestamp as interaction_datetime,

        notes::text as notes,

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
                when interaction_id is null
                then 'MISSING_INTERACTION_ID'
            end,

            case
                when crm_customer_id is null
                then 'MISSING_CRM_CUSTOMER_ID'
            end,

            case
                when interaction_datetime is null
                then 'MISSING_INTERACTION_DATETIME'
            end,

            case
                when updated_at < created_at
                then 'INVALID_INTERACTION_AUDIT_DATE'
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
