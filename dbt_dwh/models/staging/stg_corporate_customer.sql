
    {{ config(materialized='view') }}

    with source_data as (

        select *
        from {{ source('bronze', 'bronze_corporate_customer') }}

    ),

    -- 01. DATA CLEANING
    data_cleaning as (

        select
            customer_id,
            nullif(trim(company_name), '') as company_name,
            nullif(trim(tax_id::text), '') as tax_id,
            nullif(trim(registration_no), '') as registration_no,
            nullif(trim(legal_representative), '') as legal_representative,
            nullif(trim(business_type), '') as business_type,
            established_date,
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

            initcap(lower(company_name))::varchar(255)
                as company_name,

            tax_id::varchar(50) as tax_id,

            upper(registration_no)::varchar(100)
                as registration_no,

            initcap(lower(legal_representative))::varchar(255)
                as legal_representative,

            initcap(lower(business_type))::varchar(100)
                as business_type,

            established_date::date as established_date,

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
                    when company_name is null
                    then 'MISSING_COMPANY_NAME'
                end,

                case
                    when tax_id is null
                    then 'MISSING_TAX_ID'
                end,

                case
                    when legal_representative is null
                    then 'MISSING_LEGAL_REPRESENTATIVE'
                end,

                case
                    when established_date > current_date
                    then 'INVALID_ESTABLISHED_DATE'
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
