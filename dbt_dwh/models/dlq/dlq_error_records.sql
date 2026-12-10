
{{
    config(
        materialized='incremental',
        unique_key='dlq_id',
        incremental_strategy='merge',
        schema='dlq'
    )
}}

with accounts_errors as (

    select
        'bronze_accounts'::varchar as source_table,
        account_id::text as record_id,
        to_jsonb(accounts) as raw_data,
        error_reason::text as error_reason,
        null::varchar as error_column,
        _batch_id::text as batch_id,
        _bronze_created_at as bronze_created_at

    from {{ ref('stg_accounts') }} as accounts

    where validation_status = 'INVALID'

    {% if is_incremental() %}
        and _bronze_created_at >= (
            select coalesce(
                max(bronze_created_at),
                '1900-01-01'::timestamp
            ) - interval '1 hour'
            from {{ this }}
            where source_table = 'bronze_accounts'
        )
    {% endif %}

),

branches_errors as (

    select
        'bronze_branches'::varchar as source_table,
        branch_id::text as record_id,
        to_jsonb(branches) as raw_data,
        error_reason::text as error_reason,
        null::varchar as error_column,
        _batch_id::text as batch_id,
        _bronze_created_at as bronze_created_at

    from {{ ref('stg_branches') }} as branches

    where validation_status = 'INVALID'

    {% if is_incremental() %}
        and _bronze_created_at >= (
            select coalesce(max(bronze_created_at), '1900-01-01'::timestamp)
                   - interval '1 hour'
            from {{ this }}
            where source_table = 'bronze_branches'
        )
    {% endif %}

),

card_transactions_errors as (

    select
        'bronze_card_transactions'::varchar as source_table,
        card_transaction_id::text as record_id,
        to_jsonb(card_transactions) as raw_data,
        error_reason::text as error_reason,
        null::varchar as error_column,
        _batch_id::text as batch_id,
        _bronze_created_at as bronze_created_at

    from {{ ref('stg_card_transactions') }} as card_transactions

    where validation_status = 'INVALID'

    {% if is_incremental() %}
        and _bronze_created_at >= (
            select coalesce(max(bronze_created_at), '1900-01-01'::timestamp)
                   - interval '1 hour'
            from {{ this }}
            where source_table = 'bronze_card_transactions'
        )
    {% endif %}

),

cards_errors as (

    select
        'bronze_cards'::varchar as source_table,
        card_id::text as record_id,
        to_jsonb(cards) as raw_data,
        error_reason::text as error_reason,
        null::varchar as error_column,
        _batch_id::text as batch_id,
        _bronze_created_at as bronze_created_at

    from {{ ref('stg_cards') }} as cards

    where validation_status = 'INVALID'

    {% if is_incremental() %}
        and _bronze_created_at >= (
            select coalesce(max(bronze_created_at), '1900-01-01'::timestamp)
                   - interval '1 hour'
            from {{ this }}
            where source_table = 'bronze_cards'
        )
    {% endif %}

),

corporate_customer_errors as (

    select
        'bronze_corporate_customer'::varchar as source_table,
        customer_id::text as record_id,
        to_jsonb(corporate_customer) as raw_data,
        error_reason::text as error_reason,
        null::varchar as error_column,
        _batch_id::text as batch_id,
        _bronze_created_at as bronze_created_at

    from {{ ref('stg_corporate_customer') }} as corporate_customer

    where validation_status = 'INVALID'

    {% if is_incremental() %}
        and _bronze_created_at >= (
            select coalesce(max(bronze_created_at), '1900-01-01'::timestamp)
                   - interval '1 hour'
            from {{ this }}
            where source_table = 'bronze_corporate_customer'
        )
    {% endif %}

),

crm_customers_errors as (

    select
        'bronze_crm_customers'::varchar as source_table,
        crm_customer_id::text as record_id,
        to_jsonb(crm_customers) as raw_data,
        error_reason::text as error_reason,
        null::varchar as error_column,
        _batch_id::text as batch_id,
        _bronze_created_at as bronze_created_at

    from {{ ref('stg_crm_customers') }} as crm_customers

    where validation_status = 'INVALID'

    {% if is_incremental() %}
        and _bronze_created_at >= (
            select coalesce(max(bronze_created_at), '1900-01-01'::timestamp)
                   - interval '1 hour'
            from {{ this }}
            where source_table = 'bronze_crm_customers'
        )
    {% endif %}

),

currencies_errors as (

    select
        'bronze_currencies'::varchar as source_table,
        currency_code::text as record_id,
        to_jsonb(currencies) as raw_data,
        error_reason::text as error_reason,
        null::varchar as error_column,
        _batch_id::text as batch_id,
        _bronze_created_at as bronze_created_at

    from {{ ref('stg_currencies') }} as currencies

    where validation_status = 'INVALID'

    {% if is_incremental() %}
        and _bronze_created_at >= (
            select coalesce(max(bronze_created_at), '1900-01-01'::timestamp)
                   - interval '1 hour'
            from {{ this }}
            where source_table = 'bronze_currencies'
        )
    {% endif %}

),

customer_interactions_errors as (

    select
        'bronze_customer_interactions'::varchar as source_table,
        interaction_id::text as record_id,
        to_jsonb(customer_interactions) as raw_data,
        error_reason::text as error_reason,
        null::varchar as error_column,
        _batch_id::text as batch_id,
        _bronze_created_at as bronze_created_at

    from {{ ref('stg_customer_interactions') }} as customer_interactions

    where validation_status = 'INVALID'

    {% if is_incremental() %}
        and _bronze_created_at >= (
            select coalesce(max(bronze_created_at), '1900-01-01'::timestamp)
                   - interval '1 hour'
            from {{ this }}
            where source_table = 'bronze_customer_interactions'
        )
    {% endif %}

),

customers_errors as (

    select
        'bronze_customers'::varchar as source_table,
        customer_id::text as record_id,
        to_jsonb(customers) as raw_data,
        error_reason::text as error_reason,
        null::varchar as error_column,
        _batch_id::text as batch_id,
        _bronze_created_at as bronze_created_at

    from {{ ref('stg_customers') }} as customers

    where validation_status = 'INVALID'

    {% if is_incremental() %}
        and _bronze_created_at >= (
            select coalesce(max(bronze_created_at), '1900-01-01'::timestamp)
                   - interval '1 hour'
            from {{ this }}
            where source_table = 'bronze_customers'
        )
    {% endif %}

),

exchange_rates_errors as (

    select
        'bronze_exchange_rates'::varchar as source_table,
        exchange_rate_id::text as record_id,
        to_jsonb(exchange_rates) as raw_data,
        error_reason::text as error_reason,
        null::varchar as error_column,
        _batch_id::text as batch_id,
        _bronze_created_at as bronze_created_at

    from {{ ref('stg_exchange_rates') }} as exchange_rates

    where validation_status = 'INVALID'

    {% if is_incremental() %}
        and _bronze_created_at >= (
            select coalesce(max(bronze_created_at), '1900-01-01'::timestamp)
                   - interval '1 hour'
            from {{ this }}
            where source_table = 'bronze_exchange_rates'
        )
    {% endif %}

),

individual_customer_errors as (

    select
        'bronze_individual_customer'::varchar as source_table,
        customer_id::text as record_id,
        to_jsonb(individual_customer) as raw_data,
        error_reason::text as error_reason,
        null::varchar as error_column,
        _batch_id::text as batch_id,
        _bronze_created_at as bronze_created_at

    from {{ ref('stg_individual_customer') }} as individual_customer

    where validation_status = 'INVALID'

    {% if is_incremental() %}
        and _bronze_created_at >= (
            select coalesce(max(bronze_created_at), '1900-01-01'::timestamp)
                   - interval '1 hour'
            from {{ this }}
            where source_table = 'bronze_individual_customer'
        )
    {% endif %}

),

merchants_errors as (

    select
        'bronze_merchants'::varchar as source_table,
        merchant_id::text as record_id,
        to_jsonb(merchants) as raw_data,
        error_reason::text as error_reason,
        null::varchar as error_column,
        _batch_id::text as batch_id,
        _bronze_created_at as bronze_created_at

    from {{ ref('stg_merchants') }} as merchants

    where validation_status = 'INVALID'

    {% if is_incremental() %}
        and _bronze_created_at >= (
            select coalesce(max(bronze_created_at), '1900-01-01'::timestamp)
                   - interval '1 hour'
            from {{ this }}
            where source_table = 'bronze_merchants'
        )
    {% endif %}

),

relationship_managers_errors as (

    select
        'bronze_relationship_managers'::varchar as source_table,
        rm_id::text as record_id,
        to_jsonb(relationship_managers) as raw_data,
        error_reason::text as error_reason,
        null::varchar as error_column,
        _batch_id::text as batch_id,
        _bronze_created_at as bronze_created_at

    from {{ ref('stg_relationship_managers') }} as relationship_managers

    where validation_status = 'INVALID'

    {% if is_incremental() %}
        and _bronze_created_at >= (
            select coalesce(max(bronze_created_at), '1900-01-01'::timestamp)
                   - interval '1 hour'
            from {{ this }}
            where source_table = 'bronze_relationship_managers'
        )
    {% endif %}

),

transactions_errors as (

    select
        'bronze_transactions'::varchar as source_table,
        transaction_id::text as record_id,
        to_jsonb(transactions) as raw_data,
        error_reason::text as error_reason,
        null::varchar as error_column,
        _batch_id::text as batch_id,
        _bronze_created_at as bronze_created_at

    from {{ ref('stg_transactions') }} as transactions

    where validation_status = 'INVALID'

    {% if is_incremental() %}
        and _bronze_created_at >= (
            select coalesce(max(bronze_created_at), '1900-01-01'::timestamp)
                   - interval '1 hour'
            from {{ this }}
            where source_table = 'bronze_transactions'
        )
    {% endif %}

),

all_errors as (

    select
        source_table, record_id, raw_data, error_reason,
        error_column, batch_id, bronze_created_at
    from accounts_errors

    union all

    select
        source_table, record_id, raw_data, error_reason,
        error_column, batch_id, bronze_created_at
    from branches_errors

    union all

    select
        source_table, record_id, raw_data, error_reason,
        error_column, batch_id, bronze_created_at
    from card_transactions_errors

    union all

    select
        source_table, record_id, raw_data, error_reason,
        error_column, batch_id, bronze_created_at
    from cards_errors

    union all

    select
        source_table, record_id, raw_data, error_reason,
        error_column, batch_id, bronze_created_at
    from corporate_customer_errors

    union all

    select
        source_table, record_id, raw_data, error_reason,
        error_column, batch_id, bronze_created_at
    from crm_customers_errors

    union all

    select
        source_table, record_id, raw_data, error_reason,
        error_column, batch_id, bronze_created_at
    from currencies_errors

    union all

    select
        source_table, record_id, raw_data, error_reason,
        error_column, batch_id, bronze_created_at
    from customer_interactions_errors

    union all

    select
        source_table, record_id, raw_data, error_reason,
        error_column, batch_id, bronze_created_at
    from customers_errors

    union all

    select
        source_table, record_id, raw_data, error_reason,
        error_column, batch_id, bronze_created_at
    from exchange_rates_errors

    union all

    select
        source_table, record_id, raw_data, error_reason,
        error_column, batch_id, bronze_created_at
    from individual_customer_errors

    union all

    select
        source_table, record_id, raw_data, error_reason,
        error_column, batch_id, bronze_created_at
    from merchants_errors

    union all

    select
        source_table, record_id, raw_data, error_reason,
        error_column, batch_id, bronze_created_at
    from relationship_managers_errors

    union all

    select
        source_table, record_id, raw_data, error_reason,
        error_column, batch_id, bronze_created_at
    from transactions_errors

),

final as (

    select
        md5(
            coalesce(source_table, '')
            || '|'
            || coalesce(record_id, '')
            || '|'
            || coalesce(batch_id, '')
        ) as dlq_id,

        source_table,
        record_id,
        raw_data,
        error_reason,
        error_column,
        batch_id,
        bronze_created_at,
        current_timestamp as failed_at,
        'PENDING'::varchar as status

    from all_errors

)

select *
from final
