
from psycopg2 import sql


def initialize_metadata(dwh_conn):

    with dwh_conn.cursor() as cur:

        cur.execute("""
            CREATE SCHEMA IF NOT EXISTS bronze;
            CREATE SCHEMA IF NOT EXISTS bronze_temp;
            CREATE SCHEMA IF NOT EXISTS metadata;
        """)

        # Watermark metadata
        cur.execute("""
            CREATE TABLE IF NOT EXISTS metadata.ingestion_watermarks (
                source_name VARCHAR(100) NOT NULL,
                source_schema VARCHAR(100) NOT NULL,
                source_table VARCHAR(100) NOT NULL,

                load_strategy VARCHAR(20) NOT NULL,

                watermark_column VARCHAR(100),
                last_watermark TIMESTAMP,

                last_successful_batch_id UUID,
                last_successful_at TIMESTAMP,

                created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

                PRIMARY KEY (
                    source_name,
                    source_schema,
                    source_table
                ),

                CONSTRAINT chk_load_strategy
                    CHECK (load_strategy IN ('FULL', 'INCREMENTAL')),

                CONSTRAINT chk_watermark_config
                    CHECK (
                        (
                            load_strategy = 'FULL'
                            AND watermark_column IS NULL
                            AND last_watermark IS NULL
                        )
                        OR
                        (
                            load_strategy = 'INCREMENTAL'
                            AND watermark_column IS NOT NULL
                        )
                    )
            );
        """)

        # Ingestion log
        cur.execute("""
            CREATE TABLE IF NOT EXISTS metadata.ingestion_log (
                log_id BIGSERIAL PRIMARY KEY,

                batch_id UUID NOT NULL,

                source_name VARCHAR(100) NOT NULL,
                source_schema VARCHAR(100) NOT NULL,
                source_table VARCHAR(100) NOT NULL,
                target_table VARCHAR(100) NOT NULL,

                load_strategy VARCHAR(20) NOT NULL,

                start_time TIMESTAMP NOT NULL,
                end_time TIMESTAMP,

                extracted_rows BIGINT DEFAULT 0,
                inserted_rows BIGINT DEFAULT 0,
                updated_rows BIGINT DEFAULT 0,

                status VARCHAR(20) NOT NULL,
                error_message TEXT,

                created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,

                CONSTRAINT chk_log_load_strategy
                    CHECK (load_strategy IN ('FULL', 'INCREMENTAL'))
            );
        """)

    dwh_conn.commit()


def get_watermark(
    dwh_conn,
    source_name,
    source_schema,
    source_table
):

    try:
        with dwh_conn.cursor() as cur:

            cur.execute("""
                SELECT last_watermark
                FROM metadata.ingestion_watermarks
                WHERE source_name = %s
                  AND source_schema = %s
                  AND source_table = %s
                  AND load_strategy = 'INCREMENTAL'
            """, (
                source_name,
                source_schema,
                source_table
            ))

            result = cur.fetchone()

        dwh_conn.commit()

        return result[0] if result else None

    except Exception:
        dwh_conn.rollback()
        raise


def update_watermark(
    dwh_conn,
    source_name,
    source_schema,
    source_table,
    strategy,
    watermark,
    batch_id
):

    if strategy not in ("FULL", "INCREMENTAL"):
        raise ValueError(f"Unsupported strategy: {strategy}")

    if strategy == "FULL":
        watermark_column = None
        watermark = None

    else:
        watermark_column = "updated_at"

    with dwh_conn.cursor() as cur:

        cur.execute("""
            INSERT INTO metadata.ingestion_watermarks (
                source_name,
                source_schema,
                source_table,
                load_strategy,
                watermark_column,
                last_watermark,
                last_successful_batch_id,
                last_successful_at,
                created_at,
                updated_at
            )
            VALUES (
                %s, %s, %s, %s, %s, %s, %s,
                CURRENT_TIMESTAMP,
                CURRENT_TIMESTAMP,
                CURRENT_TIMESTAMP
            )

            ON CONFLICT (
                source_name,
                source_schema,
                source_table
            )

            DO UPDATE SET

                load_strategy = EXCLUDED.load_strategy,

                watermark_column = EXCLUDED.watermark_column,

                last_watermark = CASE
                    WHEN EXCLUDED.load_strategy = 'FULL'
                        THEN NULL
                    ELSE GREATEST(
                        metadata.ingestion_watermarks.last_watermark,
                        EXCLUDED.last_watermark
                    )
                END,

                last_successful_batch_id =
                    EXCLUDED.last_successful_batch_id,

                last_successful_at =
                    EXCLUDED.last_successful_at,

                updated_at = CURRENT_TIMESTAMP
        """, (
            source_name,
            source_schema,
            source_table,
            strategy,
            watermark_column,
            watermark,
            batch_id
        ))


def write_log(
    dwh_conn,
    batch_id,
    source_name,
    source_schema,
    source_table,
    target_table,
    strategy,
    start_time,
    end_time,
    extracted_rows,
    inserted_rows,
    updated_rows,
    status,
    error_message=None
):

    if strategy not in ("FULL", "INCREMENTAL"):
        raise ValueError(f"Unsupported strategy: {strategy}")

    with dwh_conn.cursor() as cur:

        cur.execute("""
            INSERT INTO metadata.ingestion_log (
                batch_id,
                source_name,
                source_schema,
                source_table,
                target_table,
                load_strategy,
                start_time,
                end_time,
                extracted_rows,
                inserted_rows,
                updated_rows,
                status,
                error_message
            )
            VALUES (
                %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s, %s
            )
        """, (
            batch_id,
            source_name,
            source_schema,
            source_table,
            target_table,
            strategy,
            start_time,
            end_time,
            extracted_rows,
            inserted_rows,
            updated_rows,
            status,
            error_message
        ))
