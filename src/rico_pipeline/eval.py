"""
eval.py — recall@5 self-test evaluation.

For each screen in this run, uses its own text as a query
and checks whether it appears in the top-5 SBERT results.
Only runs if audit passed.

Writes recall@5 score to screens_eval table.
"""
from __future__ import annotations

import os

import numpy as np
import psycopg
from pgvector.psycopg import register_vector


SBERT_VERSION = "sentence-transformers/all-MiniLM-L6-v2"
SBERT_NAME    = "sbert"


def run(**context) -> None:
    """Airflow calls this for the eval task."""
    from sentence_transformers import SentenceTransformer

    run_id = context["ti"].xcom_pull(task_ids="start_run")
    print(f"[eval] run_id={run_id}")

    sbert = SentenceTransformer(SBERT_VERSION)
    dsn   = os.environ["POSTGRES_DSN"]

    with psycopg.connect(dsn) as conn:
        register_vector(conn)

        # Get all screens for this run
        rows = _get_screens(conn, run_id)
        if not rows:
            print(f"[eval] no screens found for run_id={run_id}, skipping")
            return

        screen_ids = [r[0] for r in rows]
        texts      = [r[1] or "" for r in rows]

        hits = 0
        for i, (screen_id, text) in enumerate(zip(screen_ids, texts)):
            if not text.strip():
                continue

            # Embed the query
            query_vec = sbert.encode(
                [text], normalize_embeddings=True
            ).astype("float32")[0]

            # Find top-5 nearest text vectors
            top5 = _search_top5(conn, query_vec)

            if screen_id in top5:
                hits += 1

        recall = hits / len(screen_ids) if screen_ids else 0.0
        print(f"[eval] recall@5 = {recall:.3f} ({hits}/{len(screen_ids)})")

        # Write result to screens_eval
        _write_eval(conn, recall, len(screen_ids))

    print(f"[eval] finished")


def _get_screens(conn, run_id: str) -> list[tuple]:
    """Return (screen_id, app_package) for screens in this run."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT m.screen_id, m.app_package
            FROM   screens_metadata m
            WHERE  m.run_id = %s
            """,
            (run_id,)
        )
        return cur.fetchall()


def _search_top5(conn, query_vec: np.ndarray) -> list[int]:
    """Return top-5 screen_ids by cosine similarity to query vector."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT screen_id
            FROM   screens_embeddings
            WHERE  embedding_kind = 'text'
               AND model_name     = %s
            ORDER BY vector <-> %s
            LIMIT 5
            """,
            (SBERT_NAME, query_vec)
        )
        return [row[0] for row in cur.fetchall()]


def _write_eval(conn, recall: float, n_queries: int) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO screens_eval
                (embedding_model_version, n_queries, recall_at_5)
            VALUES (%s, %s, %s)
            """,
            (SBERT_VERSION, n_queries, recall)
        )
    conn.commit() 
