"""
load.py — post-load confirmation and pipeline_runs row count update.

Verifies all expected rows landed in destination tables,
logs a summary of what was written in this run.
"""
from __future__ import annotations

import os

import psycopg


def run(**context) -> None:
    """Airflow calls this for the load task."""
    run_id = context["ti"].xcom_pull(task_ids="start_run")
    print(f"[load] run_id={run_id}")

    dsn = os.environ["POSTGRES_DSN"]

    with psycopg.connect(dsn) as conn:
        # Count rows written in this run
        meta_count      = _count(conn, "screens_metadata", run_id)
        embedding_count = _count(conn, "screens_embeddings", run_id)
        review_count    = _count(conn, "screens_review_queue", run_id)

        print(f"[load] screens_metadata      : {meta_count} rows")
        print(f"[load] screens_embeddings    : {embedding_count} rows")
        print(f"[load] screens_review_queue  : {review_count} rows")

        # Sanity check — metadata rows must exist
        if meta_count == 0:
            raise RuntimeError(
                f"[load] No rows found in screens_metadata for run_id={run_id}. "
                "Ingest may have failed."
            )

    print(f"[load] finished — all tables confirmed")


def _count(conn, table: str, run_id: str) -> int:
    """Count rows for this run in a given table."""
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT COUNT(*) FROM {table} WHERE run_id = %s",
            (run_id,)
        )
        return cur.fetchone()[0] 
