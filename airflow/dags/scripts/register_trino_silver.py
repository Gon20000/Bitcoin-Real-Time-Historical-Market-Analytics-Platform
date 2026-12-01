"""Register Silver Delta table in Trino Catalog."""

from __future__ import annotations
from trino import dbapi
import os
import sys


def main() -> None:
    conn = None
    cur = None

    try:
        conn = dbapi.connect(
            host=os.getenv("TRINO_HOST", "trino"),
            port=int(os.getenv("TRINO_PORT", "8080")),
            user="admin",
            catalog="delta",
            schema="default",
        )

        cur = conn.cursor()
        cur.execute("CREATE SCHEMA IF NOT EXISTS delta.silver")
        cur.fetchall()

        cur.execute("CREATE SCHEMA IF NOT EXISTS delta.gold")
        cur.fetchall()

        cur.execute("SHOW TABLES FROM delta.silver LIKE 'binance_klines_1s'")

        if not cur.fetchall():
            cur.execute(
                "CALL delta.system.register_table("
                "schema_name => 'silver', "
                "table_name => 'binance_klines_1s', "
                "table_location => '/opt/spark/data/silver/stg_binance_klines_1s')"
            )

            cur.fetchall()
            print("Registered delta.silver.binance_klines_1s in Trino catalog.")

        else:
            print(
                "Table delta.silver.binance_klines_1s is already registered in Trino."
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
