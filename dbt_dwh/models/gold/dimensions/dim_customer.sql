
{{
    config(
        materialized='incremental',
        incremental_strategy='append',
        indexes = [
            {
                'columns': ['customer_key'],
                'type': 'btree'
            },
            {
                'columns': ['customer_id'],
                'type': 'btree'
            }
        ],

        pre_hook=[
            "{% if is_incremental() %}

                -- 1. SCD Type 2: Close old version
                UPDATE {{ this }} t
                SET
                    effective_to = s._silver_created_at,
                    is_current = false,
                    _gold_updated_at = CURRENT_TIMESTAMP
                FROM {{ ref('silver_customers') }} s
                WHERE
                    s.customer_id = t.customer_id
                    AND s._silver_created_at > (
                        SELECT COALESCE(
                            MAX(_silver_created_at),
                            '1900-01-01'::timestamp
                        )
                        FROM {{ this }}
                    )
                    AND s.hash_scd2 IS DISTINCT FROM t.hash_scd2
                    AND t.is_current = true;

                -- 2. SCD Type 1: Update when SCD2 hash is unchanged
                UPDATE {{ this }} t
                SET
                    cif_no = COALESCE(s.cif_no, 'Unknown'),
                    customer_type = COALESCE(s.customer_type, 'Unknown'),
                    customer_status = COALESCE(s.customer_status, 'Unknown'),

                    full_name = CASE
                        WHEN s.customer_type = 'Corporate' THEN 'N/A'
                        ELSE COALESCE(s.full_name, 'Unknown')
                    END,

                    date_of_birth = s.date_of_birth,

                    gender = CASE
                        WHEN s.customer_type = 'Corporate' THEN 'N/A'
                        ELSE COALESCE(s.gender, 'Unknown')
                    END,

                    nationality = CASE
                        WHEN s.customer_type = 'Corporate' THEN 'N/A'
                        ELSE COALESCE(s.nationality, 'Unknown')
                    END,

                    individual_occupation = CASE
                        WHEN s.customer_type = 'Corporate' THEN 'N/A'
                        ELSE COALESCE(s.individual_occupation, 'Unknown')
                    END,

                    marital_status = CASE
                        WHEN s.customer_type = 'Corporate' THEN 'N/A'
                        ELSE COALESCE(s.marital_status, 'Unknown')
                    END,

                    age_group = CASE
                        WHEN s.customer_type = 'Corporate' THEN 'N/A'
                        WHEN s.date_of_birth IS NULL THEN 'Unknown'
                        WHEN DATE_PART('year', AGE(CURRENT_DATE, s.date_of_birth)) < 18
                            THEN 'Under 18'
                        WHEN DATE_PART('year', AGE(CURRENT_DATE, s.date_of_birth)) BETWEEN 18 AND 25
                            THEN '18-25'
                        WHEN DATE_PART('year', AGE(CURRENT_DATE, s.date_of_birth)) BETWEEN 26 AND 35
                            THEN '26-35'
                        WHEN DATE_PART('year', AGE(CURRENT_DATE, s.date_of_birth)) BETWEEN 36 AND 45
                            THEN '36-45'
                        WHEN DATE_PART('year', AGE(CURRENT_DATE, s.date_of_birth)) BETWEEN 46 AND 55
                            THEN '46-55'
                        ELSE 'Above 55'
                    END,

                    income_segment = CASE
                        WHEN s.customer_type = 'Corporate' THEN 'N/A'
                        WHEN s.monthly_income IS NULL THEN 'Unknown'
                        WHEN s.monthly_income < 5000000 THEN 'Very Low'
                        WHEN s.monthly_income < 10000000 THEN 'Low'
                        WHEN s.monthly_income < 30000000 THEN 'Medium'
                        WHEN s.monthly_income < 80000000 THEN 'High'
                        ELSE 'Very High'
                    END,

                    company_name = CASE
                        WHEN s.customer_type = 'Individual' THEN 'N/A'
                        ELSE COALESCE(s.company_name, 'Unknown')
                    END,

                    business_type = CASE
                        WHEN s.customer_type = 'Individual' THEN 'N/A'
                        ELSE COALESCE(s.business_type, 'Unknown')
                    END,

                    established_date = s.established_date,

                    business_industry = CASE
                        WHEN s.customer_type = 'Individual' THEN 'N/A'
                        ELSE COALESCE(s.business_industry, 'Unknown')
                    END,

                    company_size = CASE
                        WHEN s.customer_type = 'Individual' THEN 'N/A'
                        WHEN s.employee_count IS NULL THEN 'Unknown'
                        WHEN s.employee_count BETWEEN 1 AND 9 THEN 'Micro'
                        WHEN s.employee_count BETWEEN 10 AND 49 THEN 'Small'
                        WHEN s.employee_count BETWEEN 50 AND 249 THEN 'Medium'
                        WHEN s.employee_count BETWEEN 250 AND 999 THEN 'Large'
                        WHEN s.employee_count >= 1000 THEN 'Very Large'
                        ELSE 'Unknown'
                    END,

                    revenue_segment = CASE
                        WHEN s.customer_type = 'Individual' THEN 'N/A'
                        WHEN s.annual_revenue IS NULL THEN 'Unknown'
                        WHEN s.annual_revenue < 1000000000 THEN 'Very Low'
                        WHEN s.annual_revenue < 10000000000 THEN 'Low'
                        WHEN s.annual_revenue < 50000000000 THEN 'Medium'
                        WHEN s.annual_revenue < 200000000000 THEN 'High'
                        ELSE 'Very High'
                    END,

                    business_age_group = CASE
                        WHEN s.customer_type = 'Individual' THEN 'N/A'
                        WHEN s.established_date IS NULL THEN 'Unknown'
                        WHEN s.established_date > CURRENT_DATE THEN 'Unknown'
                        WHEN AGE(CURRENT_DATE, s.established_date) < INTERVAL '2 years'
                            THEN 'Startup'
                        WHEN AGE(CURRENT_DATE, s.established_date) < INTERVAL '5 years'
                            THEN 'Young'
                        WHEN AGE(CURRENT_DATE, s.established_date) < INTERVAL '10 years'
                            THEN 'Established'
                        WHEN AGE(CURRENT_DATE, s.established_date) < INTERVAL '20 years'
                            THEN 'Mature'
                        ELSE 'Veteran'
                    END,

                    city = COALESCE(s.city, 'Unknown'),
                    country = COALESCE(s.country, 'Unknown'),

                    customer_segment = COALESCE(s.customer_segment, 'Unknown'),
                    customer_source = COALESCE(s.customer_source, 'Unknown'),

                    monthly_income = CASE
                        WHEN s.customer_type = 'Corporate' THEN 0
                        ELSE COALESCE(s.monthly_income, 0)
                    END,

                    annual_revenue = CASE
                        WHEN s.customer_type = 'Individual' THEN 0
                        ELSE COALESCE(s.annual_revenue, 0)
                    END,

                    employee_count = CASE
                        WHEN s.customer_type = 'Individual' THEN 0
                        ELSE COALESCE(s.employee_count, 0)
                    END,

                    created_at = s.created_at,
                    updated_at = s.updated_at,
                    _silver_created_at = s._silver_created_at,
                    _batch_id = s._batch_id,
                    _gold_updated_at = CURRENT_TIMESTAMP

                FROM {{ ref('silver_customers') }} s

                WHERE
                    s.customer_id = t.customer_id
                    AND s._silver_created_at > (
                        SELECT COALESCE(
                            MAX(_silver_created_at),
                            '1900-01-01'::timestamp
                        )
                        FROM {{ this }}
                    )
                    AND s.hash_scd2 IS NOT DISTINCT FROM t.hash_scd2
                    AND t.is_current = true;

            {% endif %}"
        ]
    )
}}

WITH watermark AS (

    {% if is_incremental() %}

        SELECT COALESCE(
            MAX(_silver_created_at),
            '1900-01-01'::timestamp
        ) AS last_silver_created_at
        FROM {{ this }}

    {% else %}

        SELECT '1900-01-01'::timestamp AS last_silver_created_at

    {% endif %}

),

source_data AS (

    SELECT
        customer_id,
        cif_no,
        customer_type,
        customer_status,
        city,
        country,
        full_name,
        date_of_birth,
        gender,
        nationality,
        individual_occupation,
        company_name,
        business_type,
        established_date,
        business_industry,
        customer_segment,
        customer_source,
        monthly_income,
        marital_status,
        annual_revenue,
        employee_count,
        created_at,
        updated_at,
        hash_scd2,
        _silver_created_at,
        _batch_id

    FROM {{ ref('silver_customers') }}

    WHERE _silver_created_at > (
        SELECT last_silver_created_at
        FROM watermark
    )

),

changed_data AS (

    SELECT s.*

    FROM source_data s

    {% if is_incremental() %}

        LEFT JOIN {{ this }} t
            ON s.customer_id = t.customer_id
            AND t.is_current = true

        WHERE
            t.customer_id IS NULL
            OR s.hash_scd2 IS DISTINCT FROM t.hash_scd2

    {% endif %}

),

-- Step 1: Prepare attributes and effective_from
final_data_base AS (

    SELECT
        customer_id,

        COALESCE(cif_no, 'Unknown') AS cif_no,

        COALESCE(customer_type, 'Unknown') AS customer_type,
        COALESCE(customer_status, 'Unknown') AS customer_status,

        CASE
            WHEN customer_type = 'Corporate' THEN 'N/A'
            ELSE COALESCE(full_name, 'Unknown')
        END AS full_name,

        date_of_birth,

        CASE
            WHEN customer_type = 'Corporate' THEN 'N/A'
            ELSE COALESCE(gender, 'Unknown')
        END AS gender,

        CASE
            WHEN customer_type = 'Corporate' THEN 'N/A'
            ELSE COALESCE(nationality, 'Unknown')
        END AS nationality,

        CASE
            WHEN customer_type = 'Corporate' THEN 'N/A'
            ELSE COALESCE(individual_occupation, 'Unknown')
        END AS individual_occupation,

        CASE
            WHEN customer_type = 'Corporate' THEN 'N/A'
            ELSE COALESCE(marital_status, 'Unknown')
        END AS marital_status,

        CASE
            WHEN customer_type = 'Corporate' THEN 'N/A'
            WHEN date_of_birth IS NULL THEN 'Unknown'
            WHEN DATE_PART('year', AGE(CURRENT_DATE, date_of_birth)) < 18
                THEN 'Under 18'
            WHEN DATE_PART('year', AGE(CURRENT_DATE, date_of_birth)) BETWEEN 18 AND 25
                THEN '18-25'
            WHEN DATE_PART('year', AGE(CURRENT_DATE, date_of_birth)) BETWEEN 26 AND 35
                THEN '26-35'
            WHEN DATE_PART('year', AGE(CURRENT_DATE, date_of_birth)) BETWEEN 36 AND 45
                THEN '36-45'
            WHEN DATE_PART('year', AGE(CURRENT_DATE, date_of_birth)) BETWEEN 46 AND 55
                THEN '46-55'
            ELSE 'Above 55'
        END AS age_group,

        CASE
            WHEN customer_type = 'Corporate' THEN 'N/A'
            WHEN monthly_income IS NULL THEN 'Unknown'
            WHEN monthly_income < 5000000 THEN 'Very Low'
            WHEN monthly_income < 10000000 THEN 'Low'
            WHEN monthly_income < 30000000 THEN 'Medium'
            WHEN monthly_income < 80000000 THEN 'High'
            ELSE 'Very High'
        END AS income_segment,

        CASE
            WHEN customer_type = 'Individual' THEN 'N/A'
            ELSE COALESCE(company_name, 'Unknown')
        END AS company_name,

        CASE
            WHEN customer_type = 'Individual' THEN 'N/A'
            ELSE COALESCE(business_type, 'Unknown')
        END AS business_type,

        established_date,

        CASE
            WHEN customer_type = 'Individual' THEN 'N/A'
            ELSE COALESCE(business_industry, 'Unknown')
        END AS business_industry,

        CASE
            WHEN customer_type = 'Individual' THEN 'N/A'
            WHEN employee_count IS NULL THEN 'Unknown'
            WHEN employee_count BETWEEN 1 AND 9 THEN 'Micro'
            WHEN employee_count BETWEEN 10 AND 49 THEN 'Small'
            WHEN employee_count BETWEEN 50 AND 249 THEN 'Medium'
            WHEN employee_count BETWEEN 250 AND 999 THEN 'Large'
            WHEN employee_count >= 1000 THEN 'Very Large'
            ELSE 'Unknown'
        END AS company_size,

        CASE
            WHEN customer_type = 'Individual' THEN 'N/A'
            WHEN annual_revenue IS NULL THEN 'Unknown'
            WHEN annual_revenue < 1000000000 THEN 'Very Low'
            WHEN annual_revenue < 10000000000 THEN 'Low'
            WHEN annual_revenue < 50000000000 THEN 'Medium'
            WHEN annual_revenue < 200000000000 THEN 'High'
            ELSE 'Very High'
        END AS revenue_segment,

        CASE
            WHEN customer_type = 'Individual' THEN 'N/A'
            WHEN established_date IS NULL THEN 'Unknown'
            WHEN established_date > CURRENT_DATE THEN 'Unknown'
            WHEN AGE(CURRENT_DATE, established_date) < INTERVAL '2 years'
                THEN 'Startup'
            WHEN AGE(CURRENT_DATE, established_date) < INTERVAL '5 years'
                THEN 'Young'
            WHEN AGE(CURRENT_DATE, established_date) < INTERVAL '10 years'
                THEN 'Established'
            WHEN AGE(CURRENT_DATE, established_date) < INTERVAL '20 years'
                THEN 'Mature'
            ELSE 'Veteran'
        END AS business_age_group,

        COALESCE(city, 'Unknown') AS city,
        COALESCE(country, 'Unknown') AS country,

        COALESCE(customer_segment, 'Unknown') AS customer_segment,
        COALESCE(customer_source, 'Unknown') AS customer_source,

        CASE
            WHEN customer_type = 'Corporate' THEN 0
            ELSE COALESCE(monthly_income, 0)
        END AS monthly_income,

        CASE
            WHEN customer_type = 'Individual' THEN 0
            ELSE COALESCE(annual_revenue, 0)
        END AS annual_revenue,

        CASE
            WHEN customer_type = 'Individual' THEN 0
            ELSE COALESCE(employee_count, 0)
        END AS employee_count,

        created_at,
        updated_at,

        hash_scd2,
        _silver_created_at,
        _batch_id,

        -- Stable version timestamp
        {% if is_incremental() %}

            CURRENT_TIMESTAMP as effective_from,

        {% else %}

            created_at as effective_from,

        {% endif %}

        '9999-12-31'::timestamp AS effective_to,
        TRUE AS is_current,

        CURRENT_TIMESTAMP AS _gold_created_at,
        CURRENT_TIMESTAMP AS _gold_updated_at

    FROM changed_data

),

-- Step 2: Generate BIGINT surrogate key
final_data AS (

    SELECT
        {{ generate_bigint_sk([
            'customer_id',
            'effective_from'
        ]) }} AS customer_key,

        *

    FROM final_data_base

)

SELECT *
FROM final_data
