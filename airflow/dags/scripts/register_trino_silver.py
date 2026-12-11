"""Register Silver Delta table in Trino Catalog."""

from __future__ import annotations

import importlib
import os
import re
import sys
from pathlib import Path

from trino import dbapi

_SCRIPTS_DIR = str(Path(__file__).resolve().parent)
if _SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, _SCRIPTS_DIR)

adls_storage = importlib.import_module("adls_storage")

IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_identifier(value: str, env_name: str) -> str:
    """Validate SQL catalog/schema/table identifier against injection."""
    if not IDENTIFIER_PATTERN.match(value):
        raise ValueError(f"Invalid SQL identifier for {env_name}: {value!r}")
    return value


def _validate_table_location(
    location: str, env_name: str = "SILVER_TABLE_LOCATION"
) -> str:
    """Validate Delta schema/table location URI/path before passing to Trino DDL."""
    if not location or "'" in location or ";" in location:
        raise ValueError(f"Invalid {env_name}: {location!r}")
    return location


def main() -> None:
    conn = None
    cur = None

    try:
        catalog = _validate_identifier(
            os.getenv("TRINO_CATALOG", "delta"), "TRINO_CATALOG"
        )
        silver_schema = _validate_identifier(
            os.getenv("TRINO_SILVER_SCHEMA", "silver"), "TRINO_SILVER_SCHEMA"
        )
        gold_schema = _validate_identifier(
            os.getenv("TRINO_GOLD_SCHEMA", "gold"), "TRINO_GOLD_SCHEMA"
        )
        table_name = _validate_identifier(
            os.getenv("SILVER_TABLE_NAME", "binance_klines_1s"), "SILVER_TABLE_NAME"
        )
        silver_schema_location = _validate_table_location(
            os.getenv("SILVER_SCHEMA_LOCATION", "/opt/spark/data/silver"),
            "SILVER_SCHEMA_LOCATION",
        )
        gold_schema_location = _validate_table_location(
            os.getenv("GOLD_SCHEMA_LOCATION", "/opt/spark/data/gold"),
            "GOLD_SCHEMA_LOCATION",
        )
        table_location = _validate_table_location(
            os.getenv("SILVER_TABLE_LOCATION")
            or os.getenv("OUTPUT_DIR")
            or adls_storage.resolve_silver_uri()
        )
        silver_schema_location = adls_storage.resolve_silver_schema_location()
        gold_schema_location = adls_storage.resolve_gold_schema_location()

        conn = dbapi.connect(
            host=os.getenv("TRINO_HOST", "trino"),
            port=int(os.getenv("TRINO_PORT", "8080")),
            user=os.getenv("TRINO_USER", "admin"),
            catalog=catalog,
            schema="default",
        )

        cur = conn.cursor()
        if silver_schema_location:
            _validate_table_location(silver_schema_location)
            cur.execute(
                f"CREATE SCHEMA IF NOT EXISTS {catalog}.{silver_schema} "
                f"WITH (location = '{silver_schema_location}')"
            )
        else:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{silver_schema}")
        cur.fetchall()

        if gold_schema_location:
            _validate_table_location(gold_schema_location)
            cur.execute(
                f"CREATE SCHEMA IF NOT EXISTS {catalog}.{gold_schema} "
                f"WITH (location = '{gold_schema_location}')"
            )
        else:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{gold_schema}")
        cur.fetchall()

        cur.execute(f"SHOW TABLES FROM {catalog}.{silver_schema} LIKE '{table_name}'")

        if not cur.fetchall():
            cur.execute(
                f"CALL {catalog}.system.register_table("
                f"schema_name => '{silver_schema}', "
                f"table_name => '{table_name}', "
                f"table_location => '{table_location}')"
            )

            cur.fetchall()
            print(
                f"Registered {catalog}.{silver_schema}.{table_name} in Trino catalog."
            )

        else:
            print(
                f"Table {catalog}.{silver_schema}.{table_name} is already registered in Trino."
            )

    except Exception as e:  # noqa: BLE001
        print(f"Error registering silver delta table in Trino: {e}", file=sys.stderr)
        sys.exit(1)

    finally:
        if cur is not None:
            cur.close()
        if conn is not None:
            conn.close()


if __name__ == "__main__":
    main()
