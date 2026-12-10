{{ config(
    materialized = 'table',
    schema = 'gold'
) }}

WITH date_spine AS (

    SELECT
        generate_series(
            DATE '2010-01-01',
            DATE '2035-12-31',
            INTERVAL '1 day'
        )::date AS date_day

),

date_dimension AS (

    SELECT
        -- Primary key
        TO_CHAR(date_day, 'YYYYMMDD')::INT AS date_key,

        date_day AS full_date,

        -- Year attributes
        EXTRACT(YEAR FROM date_day)::INT AS year,
        EXTRACT(QUARTER FROM date_day)::INT AS quarter,
        EXTRACT(MONTH FROM date_day)::INT AS month,
        EXTRACT(DAY FROM date_day)::INT AS day,

        -- Month attributes
        TO_CHAR(date_day, 'YYYY-MM') AS year_month,
        TO_CHAR(date_day, 'Month') AS month_name,
        TO_CHAR(date_day, 'Mon') AS month_short_name,

        DATE_TRUNC('month', date_day)::date AS month_start_date,

        (
            DATE_TRUNC('month', date_day)
            + INTERVAL '1 month - 1 day'
        )::date AS month_end_date,

        -- Quarter attributes
        CONCAT(
            EXTRACT(YEAR FROM date_day)::INT,
            '-Q',
            EXTRACT(QUARTER FROM date_day)::INT
        ) AS year_quarter,

        DATE_TRUNC('quarter', date_day)::date AS quarter_start_date,

        -- Week attributes
        EXTRACT(WEEK FROM date_day)::INT AS week_of_year,

        EXTRACT(ISODOW FROM date_day)::INT AS day_of_week,

        EXTRACT(DOY FROM date_day)::INT AS day_of_year,

        TO_CHAR(date_day, 'Day') AS day_name,

        -- Weekend flag
        CASE
            WHEN EXTRACT(ISODOW FROM date_day) IN (6, 7)
            THEN TRUE
            ELSE FALSE
        END AS is_weekend,

        -- Business day flag
        CASE
            WHEN EXTRACT(ISODOW FROM date_day) BETWEEN 1 AND 5
            THEN TRUE
            ELSE FALSE
        END AS is_business_day,

        -- First / Last day flags
        date_day = DATE_TRUNC('month', date_day)::date
            AS is_first_day_of_month,

        date_day = (
            DATE_TRUNC('month', date_day)
            + INTERVAL '1 month - 1 day'
        )::date AS is_last_day_of_month,

        date_day = DATE_TRUNC('quarter', date_day)::date
            AS is_first_day_of_quarter,

        date_day = (
            DATE_TRUNC('quarter', date_day)
            + INTERVAL '3 months - 1 day'
        )::date AS is_last_day_of_quarter,

        -- Year flags
        date_day = DATE_TRUNC('year', date_day)::date
            AS is_first_day_of_year,

        date_day = (
            DATE_TRUNC('year', date_day)
            + INTERVAL '1 year - 1 day'
        )::date AS is_last_day_of_year

    FROM date_spine

)

SELECT *
FROM date_dimension
ORDER BY full_date