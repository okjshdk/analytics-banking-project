
import psycopg2

from .source_config import (
    SOURCE_DATABASES,
    DWH_DATABASE
)


def create_connection(config):
    return psycopg2.connect(
        host=config["host"],
        port=config["port"],
        dbname=config["dbname"],
        user=config["user"],
        password=config["password"]
    )


def create_source_connections():
    connections = {}

    for source_name, config in SOURCE_DATABASES.items():
        connections[source_name] = create_connection(config)

    return connections


def create_dwh_connection():
    return create_connection(DWH_DATABASE)


def close_connections(connections):
    for conn in connections.values():
        if conn and not conn.closed:
            conn.close()
