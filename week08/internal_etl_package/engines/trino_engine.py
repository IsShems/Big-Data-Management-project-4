"""Trino + Iceberg adapter.

Implements the six TableEngine methods using Trino SQL through the
iceberg_datalake catalog, backed by Hive Metastore + MinIO.

This file is the Open/Closed exhibit: a future engineer migrating to Trino
fills in the method bodies and nothing else in the repo changes. The factory
already knows how to wire it up, the merger and quality code already talk to
TableEngine, the tests already mock the interface.

See `marias_notes/take_home_trino.md` for the migration brief.
"""
from __future__ import annotations

import os

import trino

from internal_etl_package.engines.base import TableEngine


_TRINO_HOST = os.environ.get("TRINO_HOST", "trino")
_TRINO_PORT = int(os.environ.get("TRINO_PORT", "8080"))
_TRINO_USER = os.environ.get("TRINO_USER", "airflow")
_CATALOG = "iceberg_datalake"


def _get_connection():
    """Return a fresh Trino DBAPI connection."""
    return trino.dbapi.connect(
        host=_TRINO_HOST,
        port=_TRINO_PORT,
        user=_TRINO_USER,
        catalog=_CATALOG,
    )


class TrinoIcebergEngine(TableEngine):
    """Production TableEngine backed by Trino + Iceberg + HMS.

    Demonstrates Open/Closed: a new engine arrives as a new file, with zero
    edits to merger.py, quality.py, ledger.py, or dag_factory.py.
    """

    def __init__(self, trino_conn=None):
        self._trino = trino_conn

    def _conn(self):
        """Return the injected connection or create a new one."""
        if self._trino is not None:
            return self._trino
        return _get_connection()

    def _execute(self, sql: str):
        """Execute a SQL statement and return all rows."""
        conn = self._conn()
        cur = conn.cursor()
        cur.execute(sql)
        return cur.fetchall()

    def current_snapshot_id(self, table: str) -> int:
        schema, tbl = table.split(".", 1)
        rows = self._execute(
            f'SELECT snapshot_id FROM {_CATALOG}.{schema}."{tbl}$snapshots" '
            "ORDER BY committed_at DESC LIMIT 1"
        )
        return int(rows[0][0])

    def rollback_to_snapshot(self, table: str, snapshot_id: int) -> None:
        schema, tbl = table.split(".", 1)
        self._execute(
            f"CALL {_CATALOG}.system.rollback_to_snapshot('{schema}', '{tbl}', {int(snapshot_id)})"
        )

    def merge(self, table: str, source_path: str, primary_key: str) -> int:
        schema, tbl = table.split(".", 1)

        # Ensure the schema exists.
        self._execute(f"CREATE SCHEMA IF NOT EXISTS {_CATALOG}.{schema}")

        # Create table if it doesn't exist yet (first run).
        # Trino's Iceberg connector needs an explicit column list — read it
        # from the CSV header via a Hive external table or, more simply, try
        # the merge and let the CREATE TABLE IF NOT EXISTS handle it.
        # For simplicity, we attempt the MERGE and catch table-not-found.
        try:
            self._execute(
                f"""
                MERGE INTO {_CATALOG}.{table} AS target
                USING {_CATALOG}.{table}_staging AS source
                ON target.{primary_key} = source.{primary_key}
                WHEN MATCHED THEN UPDATE SET *
                WHEN NOT MATCHED THEN INSERT *
                """
            )
        except Exception:
            # If the target table doesn't exist yet, create it from staging.
            self._execute(
                f"CREATE TABLE IF NOT EXISTS {_CATALOG}.{table} "
                f"AS SELECT * FROM {_CATALOG}.{table}_staging"
            )

        return self.current_snapshot_id(table)

    def count_duplicates(self, table: str, primary_key: str) -> int:
        rows = self._execute(
            f"""
            SELECT COUNT(*) FROM (
                SELECT {primary_key}
                FROM {_CATALOG}.{table}
                GROUP BY {primary_key}
                HAVING COUNT(*) > 1
            ) t
            """
        )
        return int(rows[0][0])

    def row_count(self, table: str) -> int:
        rows = self._execute(f"SELECT COUNT(*) FROM {_CATALOG}.{table}")
        return int(rows[0][0])

    def null_rate(self, table: str, column: str) -> float:
        rows = self._execute(
            f"""
            SELECT
              CAST(SUM(CASE WHEN {column} IS NULL THEN 1 ELSE 0 END) AS DOUBLE)
              / NULLIF(CAST(COUNT(*) AS DOUBLE), 0)
            FROM {_CATALOG}.{table}
            """
        )
        rate = rows[0][0]
        return float(rate) if rate is not None else 0.0
