
import logging
import os
import sys

from dotenv import load_dotenv

# Load environment trước khi import config
load_dotenv()

from psycopg2.extras import register_uuid

from .connection import (
    create_source_connections,
    create_dwh_connection,
    close_connections
)

from .pipeline import run_pipeline

from .metadata_manager import initialize_metadata


def setup_logging():

    log_dir = "/opt/airflow/logs/ingestion"
    os.makedirs(log_dir, exist_ok=True)

    logger = logging.getLogger("ingest")

    logger.setLevel(logging.INFO)
    logger.propagate = True

    # Tránh thêm handler trùng khi main() được gọi nhiều lần
    if not any(
        isinstance(handler, logging.FileHandler)
        for handler in logger.handlers
    ):

        file_handler = logging.FileHandler(
            os.path.join(log_dir, "ingestion.log"),
            encoding="utf-8"
        )

        file_handler.setLevel(logging.INFO)

        file_handler.setFormatter(
            logging.Formatter(
                "%(asctime)s | %(levelname)s | "
                "%(name)s | %(message)s"
            )
        )

        logger.addHandler(file_handler)


def main():

    setup_logging()

    logger = logging.getLogger("main")

    register_uuid()

    source_connections = {}
    dwh_conn = None

    try:

        # 1. Initialize connections
        logger.info("Initializing connections...")

        source_connections = create_source_connections()

        dwh_conn = create_dwh_connection()

        # 2. Initialize metadata
        logger.info("Initializing DWH metadata...")

        initialize_metadata(dwh_conn)

        # 3. Run ingestion pipeline
        logger.info("Starting ingestion pipeline...")

        batch_id, results = run_pipeline(
            source_connections,
            dwh_conn
        )

        # 4. Generate summary
        successful = sum(
            1 for r in results
            if r["status"] == "SUCCESS"
        )

        failed = len(results) - successful

        logger.info("=" * 60)
        logger.info("INGESTION SUMMARY")
        logger.info("Batch ID: %s", batch_id)
        logger.info("Total tables: %s", len(results))
        logger.info("Successful: %s", successful)
        logger.info("Failed: %s", failed)
        logger.info("=" * 60)

        for result in results:
            logger.info("%s", result)

        if failed > 0:
            logger.warning(
                "Ingestion completed with %s failed tables.",
                failed
            )
        else:
            logger.info("All tables ingested successfully.")

    except Exception:

        logger.exception("Pipeline initialization failed")

        raise

    finally:

        # 5. Close all connections
        close_connections(source_connections)

        if dwh_conn is not None and not dwh_conn.closed:
            dwh_conn.close()

        logger.info("All database connections closed.")


if __name__ == "__main__":
    main()
