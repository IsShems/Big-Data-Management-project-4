"""
metrics.py — pipeline health and data quality metrics.

Writes one row per metric to pipeline_metrics table.
Called at end of every successful run.

Health metrics:  row counts per table, run status
Quality metrics: % non-null extraction_payload, % confidence >= 0.5,
                 zero-vector count, distinct app_package count
"""
from __future__ import annotations

import os

import psycopg


def run(**context) -> None:
    """Airflow calls this — collects and persists all metrics."""
    run_id = context["ti"].xcom_pull(task_ids="start_run")
    print(f"[metrics] run_id={run_id}")

    dsn = os.environ["POSTGRES_DSN"]

    with psycopg.connect(dsn) as conn:
        _collect_health_metrics(conn, run_id)
        _collect_quality_metrics(conn, run_id)
        write_summary_log(conn, run_id)

    print(f"[metrics] finished")


def record(
    conn,
    run_id: str,
    metric_name: str,
    value: float = None,
    text: str = None,
) -> None:
    """Insert one metric row into pipeline_metrics."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO pipeline_metrics
                (run_id, metric_name, metric_value, metric_text)
            VALUES (%s, %s, %s, %s)
            """,
            (run_id, metric_name, value, text)
        )
    conn.commit()


def _collect_health_metrics(conn, run_id: str) -> None:
    """Row counts per destination table for this run."""
    tables = [
        "screens_metadata",
        "screens_embeddings",
        "screens_review_queue",
    ]
    for table in tables:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT COUNT(*) FROM {table} WHERE run_id = %s",
                (run_id,)
            )
            count = cur.fetchone()[0]
        record(conn, run_id, f"row_count_{table}", value=float(count))
        print(f"[metrics] {table}: {count} rows")


def _collect_quality_metrics(conn, run_id: str) -> None:
    """Data quality checks on destination tables."""

    # % rows with non-null extraction_payload
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                COUNT(*) FILTER (WHERE extraction_payload IS NOT NULL)::float
                / NULLIF(COUNT(*), 0)
            FROM screens_metadata
            WHERE run_id = %s
            """,
            (run_id,)
        )
        pct_extracted = cur.fetchone()[0] or 0.0
    record(conn, run_id, "pct_non_null_extraction", value=pct_extracted)

    # % rows with confidence >= 0.5
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT
                COUNT(*) FILTER (WHERE confidence >= 0.5)::float
                / NULLIF(COUNT(*), 0)
            FROM screens_metadata
            WHERE run_id = %s
            """,
            (run_id,)
        )
        pct_confident = cur.fetchone()[0] or 0.0
    record(conn, run_id, "pct_confidence_gte_0_5", value=pct_confident)

    # % rows in review queue
    with conn.cursor() as cur:
        cur.execute(
            "SELECT COUNT(*) FROM screens_review_queue WHERE run_id = %s",
            (run_id,)
        )
        review_count = cur.fetchone()[0]
    with conn.cursor() as cur:
        cur.execute(
            "SELECT COUNT(*) FROM screens_metadata WHERE run_id = %s",
            (run_id,)
        )
        meta_count = cur.fetchone()[0]

    pct_review = review_count / meta_count if meta_count > 0 else 0.0
    record(conn, run_id, "pct_in_review_queue", value=pct_review)

    # Zero-vector check (pure zero vectors = silent embedder bug)
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT COUNT(*)
            FROM screens_embeddings
            WHERE run_id = %s
              AND vector_norm(vector) = 0
            """,
            (run_id,)
        )
        zero_vectors = cur.fetchone()[0]
    record(conn, run_id, "zero_vector_count", value=float(zero_vectors))

    # Distinct app_package count (sanity: did we process same app repeatedly?)
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT COUNT(DISTINCT app_package)
            FROM screens_metadata
            WHERE run_id = %s
            """,
            (run_id,)
        )
        distinct_apps = cur.fetchone()[0]
    record(conn, run_id, "distinct_app_package_count", value=float(distinct_apps))

    print(f"[metrics] pct_extracted={pct_extracted:.1%} "
          f"pct_confident={pct_confident:.1%} "
          f"zero_vectors={zero_vectors} "
          f"distinct_apps={distinct_apps}")


def write_summary_log(conn, run_id: str) -> None:
    """
    Print one-screen-tall summary to logs.
    An operator skimming Airflow logs can read this in 10 seconds.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT metric_name, metric_value, metric_text
            FROM pipeline_metrics
            WHERE run_id = %s
            ORDER BY metric_name
            """,
            (run_id,)
        )
        rows = cur.fetchall()

    print("\n" + "="*60)
    print(f"  PIPELINE HEALTH SUMMARY  |  run_id={run_id[:8]}...")
    print("="*60)
    for name, value, text in rows:
        if value is not None:
            print(f"  {name:<35} {value:.4f}")
        else:
            print(f"  {name:<35} {text}")
    print("="*60 + "\n") 
