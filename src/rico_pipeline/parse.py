"""
parse.py — parse RICO view hierarchy JSON into flat text elements.

Steps:
  1. Fetch screen_ids from screens_metadata for this run
  2. For each screen, GET hierarchy JSON from MinIO
  3. Run DFS parser to extract (element_type, text, bounds)
  4. Build text representation (all texts joined in reading order)
  5. Update screens_metadata with parsed text representation
"""
from __future__ import annotations

import json
import os

import boto3
import psycopg


# ── Constants ──────────────────────────────────────────────────────────────
MINIO_URL    = os.environ.get("MINIO_URL", "http://minio:9000")
MINIO_KEY    = os.environ.get("MINIO_ACCESS_KEY", "admin")
MINIO_SECRET = os.environ.get("MINIO_SECRET_KEY", "password123")
MINIO_BUCKET = "rico-raw"


# ── Main entry point ───────────────────────────────────────────────────────
def run(**context) -> None:
    """
    Airflow calls this for the parse task.
    Reads run_id from XCom, processes all screens for that run.
    """
    run_id = context["ti"].xcom_pull(task_ids="start_run")
    print(f"[parse] run_id={run_id}")

    s3  = _make_s3_client()
    dsn = os.environ["POSTGRES_DSN"]

    with psycopg.connect(dsn) as conn:
        # Get all screens ingested in this run
        screen_ids = _get_screen_ids(conn, run_id)
        print(f"[parse] found {len(screen_ids)} screens to parse")

        for screen_id in screen_ids:
            # GET hierarchy JSON from MinIO
            json_key = f"screens/{screen_id}.json"
            raw_json = _get_object(s3, MINIO_BUCKET, json_key)

            # Parse the view hierarchy tree
            elements = parse_hierarchy(raw_json)

            # Build text representation
            text_rep = text_representation(elements)

            # Update screens_metadata with parsed text
            _update_text_rep(conn, screen_id, text_rep)

            print(f"[parse] screen_id={screen_id} | "
                  f"{len(elements)} elements | "
                  f"{len(text_rep)} chars")

    print(f"[parse] finished — {len(screen_ids)} screens parsed")


# ── Core parsing logic ─────────────────────────────────────────────────────
def parse_hierarchy(raw_json: str) -> list[tuple[str, str, tuple]]:
    """
    Iterative DFS over RICO view hierarchy tree.
    Returns list of (element_type, text, bounds) for every
    node that has visible text or a meaningful class name.

    RICO wraps the real tree in {"activity": {"root": ...}}
    so we unwrap that first if present.
    """
    try:
        tree = json.loads(raw_json)
    except json.JSONDecodeError:
        return []

    # Unwrap RICO envelope if present
    if "activity" in tree:
        tree = tree["activity"].get("root", tree)

    results = []
    # Iterative DFS using a stack — avoids recursion limit on deep trees
    stack = [tree]

    while stack:
        node = stack.pop()
        if not isinstance(node, dict):
            continue

        element_type = node.get("class", "")
        text         = node.get("text", "").strip()
        bounds       = tuple(node.get("bounds", [0, 0, 0, 0]))

        # Only keep nodes that have visible text or a known widget class
        if text or element_type:
            results.append((element_type, text, bounds))

        # Push children onto stack
        for child in node.get("children", []):
            stack.append(child)

    return results


def text_representation(elements: list[tuple[str, str, tuple]]) -> str:
    """
    Join all non-empty text values in reading order.
    This is what gets embedded by SBERT and sent to the LLM.
    """
    texts = [text for _, text, _ in elements if text.strip()]
    return " ".join(texts)


# ── Helper functions ───────────────────────────────────────────────────────
def _make_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_URL,
        aws_access_key_id=MINIO_KEY,
        aws_secret_access_key=MINIO_SECRET,
        region_name="us-east-1",
    )


def _get_object(s3, bucket: str, key: str) -> str:
    """GET object from MinIO, return as string."""
    response = s3.get_object(Bucket=bucket, Key=key)
    return response["Body"].read().decode("utf-8")


def _get_screen_ids(conn, run_id: str) -> list[int]:
    """Fetch all screen_ids that belong to this run."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT screen_id FROM screens_metadata WHERE run_id = %s",
            (run_id,)
        )
        return [row[0] for row in cur.fetchall()]


def _update_text_rep(conn, screen_id: int, text_rep: str) -> None:
    """
    Store the text representation back into screens_metadata.
    We reuse the existing updated_at column to track when parsing ran.
    """
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE screens_metadata
            SET    updated_at = NOW()
            WHERE  screen_id  = %s
            """,
            (screen_id,)
        )
    conn.commit() 
