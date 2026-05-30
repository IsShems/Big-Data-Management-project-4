"""
embed.py — image and text embedding tasks.

run_image: CLIP ViT-B-32 → 512-d vectors → screens_embeddings (kind='image')
run_text:  SBERT all-MiniLM-L6-v2 → 384-d vectors → screens_embeddings (kind='text')

Both use INSERT ... ON CONFLICT DO NOTHING for idempotency.
Both write run_id + source_fingerprint on every row.
"""
from __future__ import annotations

import hashlib
import io
import os

import boto3
import numpy as np
import psycopg
import torch
from pgvector.psycopg import register_vector

# ── Constants ──────────────────────────────────────────────────────────────
MINIO_URL    = os.environ.get("MINIO_URL", "http://minio:9000")
MINIO_KEY    = os.environ.get("MINIO_ACCESS_KEY", "admin")
MINIO_SECRET = os.environ.get("MINIO_SECRET_KEY", "password123")
MINIO_BUCKET = "rico-raw"

CLIP_ARCH     = "ViT-B-32"
CLIP_PRETRAIN = "laion2b_s34b_b79k"
CLIP_VERSION  = f"open-clip-{CLIP_ARCH}-{CLIP_PRETRAIN}"
CLIP_NAME     = "open_clip"

SBERT_VERSION = "sentence-transformers/all-MiniLM-L6-v2"
SBERT_NAME    = "sbert"


# ── Image embedding ────────────────────────────────────────────────────────
def run_image(**context) -> None:
    """Airflow calls this for the embed_image task."""
    import open_clip
    from PIL import Image

    run_id = context["ti"].xcom_pull(task_ids="start_run")
    print(f"[embed_image] run_id={run_id}")

    # Load CLIP model
    model, _, preprocess = open_clip.create_model_and_transforms(
        CLIP_ARCH, pretrained=CLIP_PRETRAIN
    )
    model.eval()

    s3  = _make_s3_client()
    dsn = os.environ["POSTGRES_DSN"]

    with psycopg.connect(dsn) as conn:
        register_vector(conn)
        screen_ids = _get_screen_ids(conn, run_id)
        print(f"[embed_image] embedding {len(screen_ids)} screens")

        for screen_id in screen_ids:
            # Fetch PNG from MinIO
            png_bytes = _get_bytes(s3, MINIO_BUCKET, f"screens/{screen_id}.png")

            # Compute fingerprint of input
            fingerprint = hashlib.sha256(png_bytes).hexdigest()

            # Preprocess and embed
            image = Image.open(io.BytesIO(png_bytes)).convert("RGB")
            tensor = preprocess(image).unsqueeze(0)

            with torch.no_grad():
                vector = model.encode_image(tensor)
                vector = torch.nn.functional.normalize(vector, dim=-1)
                vector_np = vector.squeeze().numpy().astype("float32")

            # Insert into screens_embeddings
            _insert_embedding(
                conn,
                screen_id=screen_id,
                model_name=CLIP_NAME,
                model_version=CLIP_VERSION,
                embedding_kind="image",
                vector=vector_np,
                run_id=run_id,
                source_fingerprint=fingerprint,
            )
            print(f"[embed_image] screen_id={screen_id} done")

    print(f"[embed_image] finished — {len(screen_ids)} vectors inserted")


# ── Text embedding ─────────────────────────────────────────────────────────
def run_text(**context) -> None:
    """Airflow calls this for the embed_text task."""
    from sentence_transformers import SentenceTransformer

    run_id = context["ti"].xcom_pull(task_ids="start_run")
    print(f"[embed_text] run_id={run_id}")

    sbert = SentenceTransformer(SBERT_VERSION)

    dsn = os.environ["POSTGRES_DSN"]

    with psycopg.connect(dsn) as conn:
        register_vector(conn)
        rows = _get_screens_with_text(conn, run_id)
        print(f"[embed_text] embedding {len(rows)} screens")

        screen_ids = [r[0] for r in rows]
        texts      = [r[1] or "" for r in rows]

        # Batch embed all texts at once
        vectors = sbert.encode(
            texts,
            normalize_embeddings=True,
            show_progress_bar=False,
        ).astype("float32")

        for screen_id, text, vector_np in zip(screen_ids, texts, vectors):
            fingerprint = hashlib.sha256(text.encode()).hexdigest()

            _insert_embedding(
                conn,
                screen_id=screen_id,
                model_name=SBERT_NAME,
                model_version=SBERT_VERSION,
                embedding_kind="text",
                vector=vector_np,
                run_id=run_id,
                source_fingerprint=fingerprint,
            )
            print(f"[embed_text] screen_id={screen_id} done")

    print(f"[embed_text] finished — {len(screen_ids)} vectors inserted")


# ── Shared helpers ─────────────────────────────────────────────────────────
def _insert_embedding(
    conn,
    screen_id: int,
    model_name: str,
    model_version: str,
    embedding_kind: str,
    vector: np.ndarray,
    run_id: str,
    source_fingerprint: str,
) -> None:
    """
    Insert one embedding row.
    ON CONFLICT DO NOTHING = idempotent — safe to re-run.
    """
    sql = """
        INSERT INTO screens_embeddings (
            screen_id, model_name, model_version,
            embedding_kind, vector,
            run_id, source_fingerprint
        ) VALUES (
            %s, %s, %s, %s, %s, %s, %s
        )
        ON CONFLICT (screen_id, model_name, model_version, embedding_kind)
        DO NOTHING
    """
    with conn.cursor() as cur:
        cur.execute(sql, (
            screen_id,
            model_name,
            model_version,
            embedding_kind,
            vector,
            run_id,
            source_fingerprint,
        ))
    conn.commit()


def _make_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_URL,
        aws_access_key_id=MINIO_KEY,
        aws_secret_access_key=MINIO_SECRET,
        region_name="us-east-1",
    )


def _get_bytes(s3, bucket: str, key: str) -> bytes:
    return s3.get_object(Bucket=bucket, Key=key)["Body"].read()


def _get_screen_ids(conn, run_id: str) -> list[int]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT screen_id FROM screens_metadata WHERE run_id = %s",
            (run_id,)
        )
        return [row[0] for row in cur.fetchall()]


def _get_screens_with_text(conn, run_id: str) -> list[tuple]:
    """Return (screen_id, text_representation) for all screens in this run."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT screen_id, app_package
            FROM   screens_metadata
            WHERE  run_id = %s
            """,
            (run_id,)
        )
        return cur.fetchall() 
