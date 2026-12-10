
import uuid
import logging

from datetime import datetime

from .source_config import SOURCE_DATABASES

from .metadata_manager import get_watermark

from .extract import (
    get_table_metadata,
    extract_to_buffer
)

from .load import load_and_merge


logger = logging.getLogger(__name__)


def run_table_pipeline(
    source_name,
    source_config,
    source_conn,
    dwh_conn,
    source_table,
    target_table,
    strategy,
    batch_id
):

    start_time = datetime.now()

    source_schema = source_config["schema"]

    buffer = None

    try:

        if strategy not in ("FULL", "INCREMENTAL"):
            raise ValueError(
                f"Unsupported strategy: {strategy}"
            )

        # 1. Get source metadata

        (
            source_columns,
            columns,
            primary_keys
        ) = get_table_metadata(
            source_conn,
            source_schema,
            source_table,
            strategy
        )

        # 2. Get watermark configuration

        watermark = None
        watermark_column = None

        if strategy == "INCREMENTAL":

            watermark_column = "updated_at"

            watermark = get_watermark(
                dwh_conn,
                source_name,
                source_schema,
                source_table
            )

        # 3. Extract

        logger.info(
            "Extracting %s.%s | Strategy: %s",
            source_name,
            source_table,
            strategy
        )

        buffer = extract_to_buffer(
            source_conn=source_conn,
            schema_name=source_schema,
            table_name=source_table,
            columns=columns,
            watermark=watermark,
            batch_id=batch_id,
            source_name=source_name,
            strategy=strategy,
            watermark_column=watermark_column
        )

        # 4. Load + Merge

        result = load_and_merge(
            dwh_conn=dwh_conn,
            source_name=source_name,
            source_schema=source_schema,
            source_table=source_table,
            target_table=target_table,
            source_columns=source_columns,
            columns=columns,
            primary_keys=primary_keys,
            strategy=strategy,
            buffer=buffer,
            batch_id=batch_id,
            start_time=start_time
        )

        logger.info(
            "SUCCESS | %s.%s | Strategy: %s | "
            "Extracted: %s | Inserted: %s | Updated: %s",
            source_name,
            source_table,
            strategy,
            result["extracted"],
            result["inserted"],
            result["updated"]
        )

        return result

    except Exception as error:

        logger.exception(
            "FAILED | %s.%s | Strategy: %s",
            source_name,
            source_table,
            strategy
        )

        return {
            "source": source_name,
            "table": source_table,
            "strategy": strategy,
            "status": "FAILED",
            "error": str(error)
        }

    finally:

        if buffer is not None:
            buffer.close()


def run_pipeline(
    source_connections,
    dwh_conn
):

    batch_id = uuid.uuid4()

    results = []

    logger.info("Starting batch: %s", batch_id)

    for source_name, config in SOURCE_DATABASES.items():

        source_conn = source_connections[source_name]

        for source_table, table_config in config["tables"].items():

            target_table = table_config["target"]
            strategy = table_config["strategy"]

            result = run_table_pipeline(
                source_name=source_name,
                source_config=config,
                source_conn=source_conn,
                dwh_conn=dwh_conn,
                source_table=source_table,
                target_table=target_table,
                strategy=strategy,
                batch_id=batch_id
            )

            results.append(result)

    # Batch summary

    success_count = sum(
        1 for result in results
        if result["status"] == "SUCCESS"
    )

    failed_count = len(results) - success_count

    logger.info(
        "Batch completed | Batch ID: %s | Total: %s | Success: %s | Failed: %s",
        batch_id,
        len(results),
        success_count,
        failed_count
    )

    return batch_id, results
