"""
ingest.py — fetch RICO screens from HuggingFace, store in MinIO + Postgres.

Steps per screen:
  1. Stream RICO-Screen2Words dataset from HuggingFace
  2. Convert PIL image → PNG bytes
  3. Compute source_fingerprint = SHA-256 of PNG bytes
  4. PUT PNG to MinIO at screens/{screen_id}.png
  5. PUT hierarchy JSON to MinIO at screens/{screen_id}.json
  6. INSERT stub row into screens_metadata with run_id + source_fingerprint
     Uses ON CONFLICT DO NOTHING for idempotency — re-running is safe
"""
from __future__ import annotations

import hashlib
import io
import json
import os

import boto3
import psycopg
from datasets import load_dataset


# ── Constants ──────────────────────────────────────────────────────────────
MINIO_URL    = os.environ.get("MINIO_URL", "http://minio:9000")
MINIO_KEY    = os.environ.get("MINIO_ACCESS_KEY", "admin")
MINIO_SECRET = os.environ.get("MINIO_SECRET_KEY", "password123")
MINIO_BUCKET = "rico-raw"

DATASET_NAME = "rootsautomation/RICO-Screen2Words"


# ── Main entry point ───────────────────────────────────────────────────────
def run(**context) -> None:
    """
    Airflow calls this function for the ingest task.
    Reads LIMIT and run_id from XCom/params.
    """
    # Get LIMIT from DAG params
    limit = int(context["params"]["LIMIT"])

    # Get run_id passed from the start_run task via XCom
    run_id = context["ti"].xcom_pull(task_ids="start_run")

    print(f"[ingest] run_id={run_id} | processing {limit} screens")

    # Set up MinIO client
    s3 = _make_s3_client()

    # Set up Postgres connection
    dsn = os.environ["POSTGRES_DSN"]

    # Stream dataset and process screens
    rows_inserted = 0
    ds = load_dataset(DATASET_NAME, split="train", streaming=True, trust_remote_code=True)

    with psycopg.connect(dsn) as conn:
        count = 0
        for row in ds:
            if count >= limit:
                break

            screen_id = int(row["screenId"])
            app_package = row.get("app_package_name", "")
            category = row.get("category", "")

            # Step 1 — convert PIL image to PNG bytes
            png_bytes = _image_to_bytes(row["image"])

            # Step 2 — compute source fingerprint
            fingerprint = compute_fingerprint(png_bytes)

            # Step 3 — build hierarchy JSON string
            hierarchy_str = json.dumps(row.get("ui_details", {}))

            # Step 4 — PUT PNG to MinIO
            png_key = f"screens/{screen_id}.png"
            _put_object(s3, MINIO_BUCKET, png_key, png_bytes, "image/png")

            # Step 5 — PUT hierarchy JSON to MinIO
            json_key = f"screens/{screen_id}.json"
            _put_object(
                s3, MINIO_BUCKET, json_key,
                hierarchy_str.encode("utf-8"),
                "application/json"
            )

            # Step 6 — INSERT into screens_metadata (idempotent)
            _insert_metadata(
                conn,
                screen_id=screen_id,
                app_package=app_package,
                category=category,
                png_path=png_key,
                hierarchy_json_path=json_key,
                run_id=run_id,
                source_fingerprint=fingerprint,
            )

            rows_inserted += 1
            count += 1
            print(f"[ingest] screen_id={screen_id} done ({count}/{limit})")

    print(f"[ingest] finished — {rows_inserted} rows inserted")


# ── Helper functions ───────────────────────────────────────────────────────
def compute_fingerprint(data: bytes) -> str:
    """SHA-256 hash of raw bytes. Answers: did the model see exactly this?"""
    return hashlib.sha256(data).hexdigest()


def _make_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_URL,
        aws_access_key_id=MINIO_KEY,
        aws_secret_access_key=MINIO_SECRET,
        region_name="us-east-1",
    )


def _image_to_bytes(pil_image) -> bytes:
    """Convert a PIL image to raw PNG bytes."""
    buf = io.BytesIO()
    pil_image.convert("RGB").save(buf, format="PNG")
    return buf.getvalue()


def _put_object(s3, bucket: str, key: str, data: bytes, content_type: str) -> None:
    """PUT bytes to MinIO. Overwrites if already exists — safe for re-runs."""
    s3.put_object(
        Bucket=bucket,
        Key=key,
        Body=data,
        ContentType=content_type,
    )


def _insert_metadata(
    conn,
    screen_id: int,
    app_package: str,
    category: str,
    png_path: str,
    hierarchy_json_path: str,
    run_id: str,
    source_fingerprint: str,
) -> None:
    """
    Insert one row into screens_metadata.
    ON CONFLICT DO NOTHING means re-running the DAG with the same
    screen_id is completely safe — no duplicate rows, no errors.
    """
    sql = """
        INSERT INTO screens_metadata (
            screen_id, app_package, category,
            png_path, hierarchy_json_path,
            run_id, source_fingerprint
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s
        )
        ON CONFLICT (screen_id) DO NOTHING
    """
    with conn.cursor() as cur:
        cur.execute(sql, (
            screen_id,
            app_package,
            category,
            png_path,
            hierarchy_json_path,
            run_id,
            source_fingerprint,
        ))
    conn.commit() 
