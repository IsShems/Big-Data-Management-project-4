"""
audit.py — duplicate detection circuit breaker.

Checks screens_embeddings for duplicate
(screen_id, model_name, model_version, embedding_kind).

If ANY duplicates found:
  1. Logs the duplicate keys in full
  2. Writes FAILED result to audit_results table
  3. Posts to Slack
  4. Raises AuditFailedError — Airflow marks task FAILED
     and eval is skipped

This is the circuit breaker. It has authority to stop the pipeline.
"""
from __future__ import annotations

import json
import os

import psycopg

from src.rico_pipeline import AuditFailedError
from src.rico_pipeline import notify


AUDIT_NAME = "duplicate_detection"


def run(**context) -> None:
    """Airflow calls this for the audit task."""
    run_id = context["ti"].xcom_pull(task_ids="start_run")
    print(f"[audit] run_id={run_id}")

    dsn = os.environ["POSTGRES_DSN"]

    with psycopg.connect(dsn) as conn:
        duplicates = check_duplicates(conn, run_id)

        if duplicates:
            # 1 — Log every duplicate key so a human can investigate
            print(f"[audit] FAILED — {len(duplicates)} duplicate keys found:")
            for dup in duplicates:
                print(f"  screen_id={dup['screen_id']} "
                      f"model={dup['model_name']} "
                      f"version={dup['model_version']} "
                      f"kind={dup['embedding_kind']} "
                      f"count={dup['count']}")

            # 2 — Persist audit result
            _write_audit_result(
                conn,
                run_id=run_id,
                passed=False,
                details=duplicates,
            )

            # 3 — Notify Slack
            notify.audit_failed(run_id, duplicates)

            # 4 — Raise to halt the pipeline
            raise AuditFailedError(
                f"Duplicate embeddings detected for run_id={run_id}. "
                f"{len(duplicates)} duplicate keys found. "
                "Eval skipped. Check audit_results table for details."
            )

        else:
            print(f"[audit] PASSED — no duplicates found")
            _write_audit_result(
                conn,
                run_id=run_id,
                passed=True,
                details=[],
            )


def check_duplicates(conn, run_id: str) -> list[dict]:
    """
    Find any (screen_id, model_name, model_version, embedding_kind)
    combination that appears more than once in screens_embeddings.
    Returns list of dicts with the offending keys + count.
    Empty list = clean.
    """
    sql = """
        SELECT
            screen_id,
            model_name,
            model_version,
            embedding_kind,
            COUNT(*) AS cnt
        FROM screens_embeddings
        WHERE run_id = %s
        GROUP BY screen_id, model_name, model_version, embedding_kind
        HAVING COUNT(*) > 1
    """
    with conn.cursor() as cur:
        cur.execute(sql, (run_id,))
        rows = cur.fetchall()

    return [
        {
            "screen_id":      row[0],
            "model_name":     row[1],
            "model_version":  row[2],
            "embedding_kind": row[3],
            "count":          row[4],
        }
        for row in rows
    ]


def _write_audit_result(
    conn,
    run_id: str,
    passed: bool,
    details: list,
) -> None:
    """Persist audit result to audit_results table."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO audit_results (run_id, audit_name, passed, details)
            VALUES (%s, %s, %s, %s::jsonb)
            """,
            (run_id, AUDIT_NAME, passed, json.dumps(details))
        )
    conn.commit() 
