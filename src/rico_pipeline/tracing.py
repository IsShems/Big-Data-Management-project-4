"""
tracing.py — pipeline_runs table management.

Every DAG run calls start_run() first to get a run_id (UUID).
That run_id is passed to every task via Airflow XCom.
At the end, finish_run() updates the row with final status + ended_at.
"""
from __future__ import annotations

import os
import uuid
from datetime import datetime, timezone

import psycopg


def get_dsn() -> str:
    return os.environ["POSTGRES_DSN"]


def start_run(dag_run_id: str, limit_param: int) -> str:
    """
    Insert a new row into pipeline_runs.
    Returns the run_id string so the DAG can pass it to all tasks.
    """
    run_id = str(uuid.uuid4())

    sql = """
        INSERT INTO pipeline_runs (
            run_id, dag_run_id, started_at, status,
            limit_param, clip_version, sbert_version,
            llm_model, prompt_version
        ) VALUES (
            %s, %s, %s, 'running',
            %s, %s, %s, %s, %s
        )
    """

    with psycopg.connect(get_dsn()) as conn, conn.cursor() as cur:
        cur.execute(sql, (
            run_id,
            dag_run_id,
            datetime.now(timezone.utc),
            limit_param,
            "open-clip-ViT-B-32-laion2b_s34b_b79k",
            "sentence-transformers/all-MiniLM-L6-v2",
            "qwen2.5:3b",
            "v1",
        ))
        conn.commit()

    return run_id


def finish_run(run_id: str, status: str) -> None:
    """
    Update pipeline_runs with ended_at and final status.
    status must be: succeeded | failed | paused-by-audit
    """
    sql = """
        UPDATE pipeline_runs
        SET ended_at = %s,
            status   = %s
        WHERE run_id = %s
    """

    with psycopg.connect(get_dsn()) as conn, conn.cursor() as cur:
        cur.execute(sql, (
            datetime.now(timezone.utc),
            status,
            run_id,
        ))
        conn.commit() 
