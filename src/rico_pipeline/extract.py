"""
extract.py — LLM structured extraction via Ollama.

Sends text representation to local qwen2.5:3b,
parses JSON response, updates screens_metadata with:
  - extraction_payload (JSONB)
  - confidence (float)
  - prompt_version (string)

Screens with confidence < 0.5 go to screens_review_queue.
"""
from __future__ import annotations

import json
import os

import psycopg
import requests


# ── Constants ──────────────────────────────────────────────────────────────
OLLAMA_URL     = os.environ.get("OLLAMA_URL", "http://ollama:11434")
LLM_MODEL      = "qwen2.5:3b"
PROMPT_VERSION = "v1"

PROMPT_V1 = """\
You are a UI structure extractor for Android app screenshots.

Given the visible text from one screen's view hierarchy, return a single
JSON object with these fields:
  screen_type: string (e.g. "login", "settings", "home", "list")
  elements: list of strings (the key UI elements visible)
  confidence: float between 0.0 and 1.0

Return only valid JSON. No explanation, no markdown, no code fences.
"""


# ── Main entry point ───────────────────────────────────────────────────────
def run(**context) -> None:
    """Airflow calls this for the extract task."""
    run_id = context["ti"].xcom_pull(task_ids="start_run")
    print(f"[extract] run_id={run_id}")

    dsn = os.environ["POSTGRES_DSN"]

    with psycopg.connect(dsn) as conn:
        screen_ids = _get_screen_ids(conn, run_id)
        print(f"[extract] extracting {len(screen_ids)} screens")

        for screen_id in screen_ids:
            # Get text representation from MinIO via parse module
            text_rep = _get_text_rep(conn, screen_id)

            if not text_rep or not text_rep.strip():
                print(f"[extract] screen_id={screen_id} — empty text, skipping")
                continue

            # Call Ollama LLM
            payload = extract_one(text_rep)

            confidence = float(payload.get("confidence", 0.0))

            # Update screens_metadata
            _update_extraction(
                conn,
                screen_id=screen_id,
                payload=payload,
                confidence=confidence,
                prompt_version=PROMPT_VERSION,
            )

            # Low confidence → review queue
            if confidence < 0.5:
                _insert_review_queue(
                    conn,
                    screen_id=screen_id,
                    reason=f"low confidence: {confidence:.2f}",
                    raw_output=json.dumps(payload),
                    run_id=run_id,
                )
                print(f"[extract] screen_id={screen_id} → review queue "
                      f"(confidence={confidence:.2f})")
            else:
                print(f"[extract] screen_id={screen_id} OK "
                      f"(confidence={confidence:.2f})")

    print(f"[extract] finished — {len(screen_ids)} screens processed")


# ── Core extraction logic ──────────────────────────────────────────────────
def extract_one(text: str) -> dict:
    """
    Send one text representation to Ollama.
    Returns parsed JSON dict. Falls back to empty dict on any error.
    """
    try:
        response = requests.post(
            f"{OLLAMA_URL}/api/generate",
            json={
                "model":  LLM_MODEL,
                "prompt": f"{PROMPT_V1}\n\nScreen text:\n{text}",
                "stream": False,
            },
            timeout=60,
        )
        response.raise_for_status()
        raw = response.json().get("response", "")

        # Strip markdown code fences if model adds them
        cleaned = raw.strip().strip("```json").strip("```").strip()
        return json.loads(cleaned)

    except (json.JSONDecodeError, requests.RequestException) as e:
        print(f"[extract] extract_one failed: {e}")
        return {"screen_type": "unknown", "elements": [], "confidence": 0.0}


# ── Database helpers ───────────────────────────────────────────────────────
def _get_screen_ids(conn, run_id: str) -> list[int]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT screen_id FROM screens_metadata WHERE run_id = %s",
            (run_id,)
        )
        return [row[0] for row in cur.fetchall()]


def _get_text_rep(conn, screen_id: int) -> str:
    """
    We stored app_package in screens_metadata during ingest.
    Here we re-fetch the hierarchy from MinIO via parse module.
    """
    import boto3
    from src.rico_pipeline.parse import parse_hierarchy, text_representation

    minio_url    = os.environ.get("MINIO_URL", "http://minio:9000")
    minio_key    = os.environ.get("MINIO_ACCESS_KEY", "admin")
    minio_secret = os.environ.get("MINIO_SECRET_KEY", "password123")

    s3 = boto3.client(
        "s3",
        endpoint_url=minio_url,
        aws_access_key_id=minio_key,
        aws_secret_access_key=minio_secret,
        region_name="us-east-1",
    )

    raw = s3.get_object(
        Bucket="rico-raw",
        Key=f"screens/{screen_id}.json"
    )["Body"].read().decode("utf-8")

    elements = parse_hierarchy(raw)
    return text_representation(elements)


def _update_extraction(
    conn,
    screen_id: int,
    payload: dict,
    confidence: float,
    prompt_version: str,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE screens_metadata
            SET extraction_payload = %s::jsonb,
                confidence         = %s,
                prompt_version     = %s,
                updated_at         = NOW()
            WHERE screen_id = %s
            """,
            (
                json.dumps(payload),
                confidence,
                prompt_version,
                screen_id,
            )
        )
    conn.commit()


def _insert_review_queue(
    conn,
    screen_id: int,
    reason: str,
    raw_output: str,
    run_id: str,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO screens_review_queue
                (screen_id, reason, raw_output, run_id)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            (screen_id, reason, raw_output, run_id)
        )
    conn.commit() 
