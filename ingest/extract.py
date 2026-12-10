
import tempfile

from datetime import timedelta
from psycopg2 import sql

from .source_config import BUFFER_MAX_MB, OVERLAP_MINUTES


def get_table_metadata(
    source_conn,
    schema_name,
    table_name,
    strategy
):
    """
    Lấy danh sách columns và primary keys
    từ PostgreSQL source.
    """

    with source_conn.cursor() as cur:

        cur.execute("""
            SELECT
                a.attname,
                format_type(a.atttypid, a.atttypmod),
                a.attnotnull

            FROM pg_catalog.pg_attribute a

            JOIN pg_catalog.pg_class c
                ON a.attrelid = c.oid

            JOIN pg_catalog.pg_namespace n
                ON c.relnamespace = n.oid

            WHERE n.nspname = %s
              AND c.relname = %s
              AND a.attnum > 0
              AND NOT a.attisdropped

            ORDER BY a.attnum
        """, (schema_name, table_name))

        columns = cur.fetchall()

        cur.execute("""
            SELECT
                a.attname

            FROM pg_catalog.pg_index i

            JOIN pg_catalog.pg_class c
                ON i.indrelid = c.oid

            JOIN pg_catalog.pg_namespace n
                ON c.relnamespace = n.oid

            JOIN pg_catalog.pg_attribute a
                ON a.attrelid = c.oid
               AND a.attnum = ANY(i.indkey)

            WHERE n.nspname = %s
              AND c.relname = %s
              AND i.indisprimary

            ORDER BY array_position(
                i.indkey::smallint[],
                a.attnum
            )
        """, (schema_name, table_name))

        primary_keys = [row[0] for row in cur.fetchall()]

    if not columns:
        raise ValueError(
            f"Table not found: {schema_name}.{table_name}"
        )

    if not primary_keys:
        raise ValueError(
            f"Primary key not found: {schema_name}.{table_name}"
        )

    column_names = [row[0] for row in columns]

    if strategy not in ("FULL", "INCREMENTAL"):
        raise ValueError(f"Unsupported strategy: {strategy}")

    if strategy == "INCREMENTAL" and "updated_at" not in column_names:
        raise ValueError(
            f"Missing updated_at for INCREMENTAL table: "
            f"{schema_name}.{table_name}"
        )

    return columns, column_names, primary_keys



import tempfile

from datetime import timedelta
from psycopg2 import sql

from .source_config import BUFFER_MAX_MB, OVERLAP_MINUTES


def extract_to_buffer(
    source_conn,
    schema_name,
    table_name,
    columns,
    watermark,
    batch_id,
    source_name,
    strategy,
    watermark_column=None,
    overlap_minutes=OVERLAP_MINUTES
):

    if strategy not in ("FULL", "INCREMENTAL"):
        raise ValueError(
            f"Unsupported strategy: {strategy}"
        )

    column_identifiers = [
        sql.Identifier(column)
        for column in columns
    ]

    where_clause = sql.SQL("")

    # Chỉ INCREMENTAL mới sử dụng watermark
    if strategy == "INCREMENTAL":

        if not watermark_column:
            raise ValueError(
                "watermark_column is required for INCREMENTAL"
            )

        if watermark_column not in columns:
            raise ValueError(
                f"Watermark column not found: {watermark_column}"
            )

        if watermark is not None:

            lower_bound = watermark - timedelta(
                minutes=overlap_minutes
            )

            where_clause = sql.SQL("""
                WHERE {} >= {}
            """).format(
                sql.Identifier(watermark_column),
                sql.Literal(lower_bound)
            )

    copy_sql = sql.SQL("""
        COPY (
            SELECT
                {},
                CURRENT_TIMESTAMP AS _bronze_created_at,
                {} AS _batch_id,
                {} AS _source

            FROM {}.{}

            {}

        )
        TO STDOUT
        WITH (
            FORMAT CSV,
            HEADER FALSE,
            ENCODING 'UTF8'
        )
    """).format(
        sql.SQL(", ").join(column_identifiers),
        sql.Literal(str(batch_id)),
        sql.Literal(source_name),
        sql.Identifier(schema_name),
        sql.Identifier(table_name),
        where_clause
    )

    buffer = tempfile.SpooledTemporaryFile(
        max_size=BUFFER_MAX_MB * 1024 * 1024,
        mode="w+b"
    )

    try:

        with source_conn.cursor() as cur:
            cur.copy_expert(
                copy_sql.as_string(source_conn),
                buffer
            )

        source_conn.commit()
        buffer.seek(0)

        return buffer

    except Exception:
        source_conn.rollback()
        buffer.close()
        raise