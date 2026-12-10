
from psycopg2 import sql

from .metadata_manager import (
    update_watermark,
    write_log
)


def ensure_target_tables(
    dwh_conn,
    target_table,
    source_columns,
    primary_keys
):
    """
    Tạo bronze và bronze_temp table
    dựa trên cấu trúc source.
    """

    with dwh_conn.cursor() as cur:

        target_definitions = []

        for name, data_type, not_null in source_columns:

            definition = sql.SQL("{} {}").format(
                sql.Identifier(name),
                sql.SQL(data_type)
            )

            if not_null:
                definition += sql.SQL(" NOT NULL")

            target_definitions.append(definition)

        # Primary key chỉ có trong bronze
        pk_definition = sql.SQL(
            "PRIMARY KEY ({})"
        ).format(
            sql.SQL(", ").join(
                sql.Identifier(pk)
                for pk in primary_keys
            )
        )

        # Metadata columns
        metadata_definitions = sql.SQL("""
            _bronze_created_at TIMESTAMP,
            _batch_id UUID,
            _source VARCHAR(100)
        """)

        target_table_sql = sql.Identifier(target_table)

        for schema_name, add_primary_key in [
            ("bronze", True),
            ("bronze_temp", False)
        ]:

            definitions = target_definitions.copy()

            definitions.append(metadata_definitions)

            if add_primary_key:
                definitions.append(pk_definition)

            create_sql = sql.SQL("""
                CREATE TABLE IF NOT EXISTS {}.{} (
                    {}
                )
            """).format(
                sql.Identifier(schema_name),
                target_table_sql,
                sql.SQL(", ").join(definitions)
            )

            cur.execute(create_sql)


def copy_to_temp(
    dwh_conn,
    target_table,
    columns,
    buffer
):
    """
    COPY dữ liệu từ Python buffer
    vào bronze_temp.
    """

    copy_columns = columns + [
        "_bronze_created_at",
        "_batch_id",
        "_source"
    ]

    copy_sql = sql.SQL("""
        COPY bronze_temp.{} (
            {}
        )
        FROM STDIN
        WITH (
            FORMAT CSV,
            HEADER FALSE,
            ENCODING 'UTF8'
        )
    """).format(
        sql.Identifier(target_table),
        sql.SQL(", ").join(
            sql.Identifier(col)
            for col in copy_columns
        )
    )

    buffer.seek(0)

    with dwh_conn.cursor() as cur:

        cur.copy_expert(
            copy_sql.as_string(dwh_conn),
            buffer
        )


def merge_to_staging(
    dwh_conn,
    target_table,
    columns,
    primary_keys,
    batch_id
):
    """
    UPSERT bronze_temp -> bronze.
    """

    all_columns = columns + [
        "_bronze_created_at",
        "_batch_id",
        "_source"
    ]

    column_sql = sql.SQL(", ").join(
        sql.Identifier(col)
        for col in all_columns
    )

    conflict_columns = sql.SQL(", ").join(
        sql.Identifier(col)
        for col in primary_keys
    )

    # Không UPDATE _bronze_created_at
    update_columns = [
        col for col in all_columns
        if col not in primary_keys
        and col != "_bronze_created_at"
    ]

    update_sql = sql.SQL(", ").join(
        sql.SQL("{} = EXCLUDED.{}").format(
            sql.Identifier(col),
            sql.Identifier(col)
        )
        for col in update_columns
    )

    with dwh_conn.cursor() as cur:

        # 1. Count extracted rows
        cur.execute(
            sql.SQL("""
                SELECT COUNT(*)
                FROM bronze_temp.{}
                WHERE _batch_id = %s
            """).format(
                sql.Identifier(target_table)
            ),
            (batch_id,)
        )

        extracted_rows = cur.fetchone()[0]

        # 2. Count existing records in bronze
        join_condition = sql.SQL(" AND ").join(
            sql.SQL("target.{} = temp.{}").format(
                sql.Identifier(pk),
                sql.Identifier(pk)
            )
            for pk in primary_keys
        )

        cur.execute(
            sql.SQL("""
                SELECT COUNT(*)
                FROM bronze_temp.{} AS temp

                JOIN bronze.{} AS target
                    ON {}

                WHERE temp._batch_id = %s
            """).format(
                sql.Identifier(target_table),
                sql.Identifier(target_table),
                join_condition
            ),
            (batch_id,)
        )

        updated_rows = cur.fetchone()[0]
        inserted_rows = extracted_rows - updated_rows

        # 3. UPSERT
        if extracted_rows > 0:

            merge_sql = sql.SQL("""
                INSERT INTO bronze.{} AS target (
                    {}
                )

                SELECT {}

                FROM bronze_temp.{}

                WHERE _batch_id = %s

                ON CONFLICT ({})
                DO UPDATE SET {}
            """).format(
                sql.Identifier(target_table),
                column_sql,
                column_sql,
                sql.Identifier(target_table),
                conflict_columns,
                update_sql
            )

            cur.execute(
                merge_sql,
                (batch_id,)
            )

        return extracted_rows, inserted_rows, updated_rows


def full_load_to_staging(
    dwh_conn,
    target_table,
    columns,
    batch_id
):
    """
    Replace all target records with current batch.
    """

    all_columns = columns + [
        "_bronze_created_at",
        "_batch_id",
        "_source"
    ]

    column_sql = sql.SQL(", ").join(
        sql.Identifier(col)
        for col in all_columns
    )

    with dwh_conn.cursor() as cur:

        # 1. Remove old data
        cur.execute(
            sql.SQL("""
                TRUNCATE TABLE bronze.{}
            """).format(
                sql.Identifier(target_table)
            )
        )

        # 2. Insert current batch
        cur.execute(
            sql.SQL("""
                INSERT INTO bronze.{} (
                    {}
                )

                SELECT {}

                FROM bronze_temp.{}

                WHERE _batch_id = %s
            """).format(
                sql.Identifier(target_table),
                column_sql,
                column_sql,
                sql.Identifier(target_table)
            ),
            (batch_id,)
        )

        loaded_rows = cur.rowcount

        return loaded_rows


def get_batch_max_watermark(
    dwh_conn,
    target_table,
    batch_id
):
    """
    Lấy updated_at lớn nhất trong batch.
    """

    with dwh_conn.cursor() as cur:

        cur.execute(
            sql.SQL("""
                SELECT MAX(updated_at)

                FROM bronze_temp.{}
                WHERE _batch_id = %s
            """).format(
                sql.Identifier(target_table)
            ),
            (batch_id,)
        )

        return cur.fetchone()[0]


def cleanup_batch(
    dwh_conn,
    target_table,
    batch_id
):
    """
    Xóa dữ liệu trung gian sau khi merge thành công.
    """

    with dwh_conn.cursor() as cur:

        cur.execute(
            sql.SQL("""
                DELETE FROM bronze_temp.{}
                WHERE _batch_id = %s
            """).format(
                sql.Identifier(target_table)
            ),
            (batch_id,)
        )


def load_and_merge(
    dwh_conn,
    source_name,
    source_schema,
    source_table,
    target_table,
    source_columns,
    columns,
    primary_keys,
    strategy,
    buffer,
    batch_id,
    start_time
):
    """
    Full transaction:

    1. Create target tables
    2. COPY into bronze_temp
    3. FULL refresh or INCREMENTAL upsert
    4. Update watermark metadata
    5. Cleanup temporary batch
    6. Write SUCCESS log
    """

    import datetime

    if strategy not in ("FULL", "INCREMENTAL"):
        raise ValueError(f"Invalid strategy: {strategy}")

    try:

        with dwh_conn:

            # 1. Ensure target tables
            ensure_target_tables(
                dwh_conn,
                target_table,
                source_columns,
                primary_keys
            )

            # 2. Copy source data into bronze_temp
            copy_to_temp(
                dwh_conn,
                target_table,
                columns,
                buffer
            )

            # 3. Load according to strategy
            if strategy == "FULL":

                loaded_rows = full_load_to_staging(
                    dwh_conn,
                    target_table,
                    columns,
                    batch_id
                )

                extracted_rows = loaded_rows
                inserted_rows = loaded_rows
                updated_rows = 0

            else:

                (
                    extracted_rows,
                    inserted_rows,
                    updated_rows
                ) = merge_to_staging(
                    dwh_conn,
                    target_table,
                    columns,
                    primary_keys,
                    batch_id
                )

            # 4. Update watermark
            max_watermark = None

            if strategy == "INCREMENTAL":

                max_watermark = get_batch_max_watermark(
                    dwh_conn,
                    target_table,
                    batch_id
                )

            update_watermark(
                dwh_conn=dwh_conn,
                source_name=source_name,
                source_schema=source_schema,
                source_table=source_table,
                strategy=strategy,
                watermark=max_watermark,
                batch_id=batch_id
            )

            # 5. Cleanup bronze_temp
            cleanup_batch(
                dwh_conn,
                target_table,
                batch_id
            )

            end_time = datetime.datetime.now()

            # 6. Write SUCCESS log
            write_log(
                dwh_conn=dwh_conn,
                batch_id=batch_id,
                source_name=source_name,
                source_schema=source_schema,
                source_table=source_table,
                target_table=target_table,
                strategy=strategy,
                start_time=start_time,
                end_time=end_time,
                extracted_rows=extracted_rows,
                inserted_rows=inserted_rows,
                updated_rows=updated_rows,
                status="SUCCESS"
            )

        return {
            "source": source_name,
            "table": source_table,
            "extracted": extracted_rows,
            "inserted": inserted_rows,
            "updated": updated_rows,
            "status": "SUCCESS"
        }

    except Exception as error:

        # Rollback transaction that failed
        dwh_conn.rollback()

        # Write FAILED log in a separate transaction
        try:

            with dwh_conn:

                write_log(
                    dwh_conn=dwh_conn,
                    batch_id=batch_id,
                    source_name=source_name,
                    source_schema=source_schema,
                    source_table=source_table,
                    target_table=target_table,
                    strategy=strategy,
                    start_time=start_time,
                    end_time=datetime.datetime.now(),
                    extracted_rows=0,
                    inserted_rows=0,
                    updated_rows=0,
                    status="FAILED",
                    error_message=str(error)
                )

        except Exception:
            dwh_conn.rollback()
            raise

        raise
