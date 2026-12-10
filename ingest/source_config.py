
import os

SOURCE_DATABASES = {
    "core_banking": {
        "host": os.getenv("CORE_DB_HOST"),
        "port": "5432",
        "dbname": os.getenv("CORE_DB_NAME"),
        "user": os.getenv("CORE_DB_USER"),
        "password": os.getenv("CORE_DB_PASSWORD"),
        "schema": "public",

        "tables": {
            "customers": {
                "target": "bronze_customers",
                "strategy": "INCREMENTAL"
            },

            "individual_customer": {
                "target": "bronze_individual_customer",
                "strategy": "INCREMENTAL"
            },

            "corporate_customer": {
                "target": "bronze_corporate_customer",
                "strategy": "INCREMENTAL"
            },

            "accounts": {
                "target": "bronze_accounts",
                "strategy": "INCREMENTAL"
            },

            "branches": {
                "target": "bronze_branches",
                "strategy": "FULL"
            },

            "transactions": {
                "target": "bronze_transactions",
                "strategy": "INCREMENTAL"
            },

            "currencies": {
                "target": "bronze_currencies",
                "strategy": "FULL"
            },

            "exchange_rates": {
                "target": "bronze_exchange_rates",
                "strategy": "FULL"
            }
        }
    },

    "card_management": {
        "host": os.getenv("CARD_DB_HOST"),
        "port": "5432",
        "dbname": os.getenv("CARD_DB_NAME"),
        "user": os.getenv("CARD_DB_USER"),
        "password": os.getenv("CARD_DB_PASSWORD"),
        "schema": "public",

        "tables": {
            "cards": {
                "target": "bronze_cards",
                "strategy": "INCREMENTAL"
            },

            "merchants": {
                "target": "bronze_merchants",
                "strategy": "FULL"
            },

            "card_transactions": {
                "target": "bronze_card_transactions",
                "strategy": "INCREMENTAL"
            }
        }
    },

    "crm": {
        "host": os.getenv("CRM_DB_HOST"),
        "port": "5432",
        "dbname": os.getenv("CRM_DB_NAME"),
        "user": os.getenv("CRM_DB_USER"),
        "password": os.getenv("CRM_DB_PASSWORD"),
        "schema": "public",

        "tables": {
            "crm_customers": {
                "target": "bronze_crm_customers",
                "strategy": "INCREMENTAL"
            },

            "relationship_managers": {
                "target": "bronze_relationship_managers",
                "strategy": "FULL"
            },

            "customer_interactions": {
                "target": "bronze_customer_interactions",
                "strategy": "INCREMENTAL"
            }
        }
    }
}

DWH_DATABASE = {
    "host": os.getenv("DWH_DB_HOST"),
    "port": "5432",
    "dbname": os.getenv("DWH_DB_NAME"),
    "user": os.getenv("DWH_DB_USER"),
    "password": os.getenv("DWH_DB_PASSWORD"),
}

OVERLAP_MINUTES = int(os.getenv("OVERLAP_MINUTES", 5))
BUFFER_MAX_MB = int(os.getenv("BUFFER_MAX_MB", 64))
