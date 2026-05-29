"""
RICO Multimodal Pipeline DAG
-----------------------------
Transforms raw RICO screens from HuggingFace into searchable
embeddings stored in Postgres + MinIO.

Stage order:
    ingest → parse → [embed_image, embed_text, extract] → load → audit → eval

The three middle tasks run in parallel.
LIMIT controls how many screens to process (dev=5, demo=50).
"""

from __future__ import annotations

import os
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models.param import Param

# ── Import our business logic modules 
from src.rico_pipeline import ingest
from src.rico_pipeline import parse
from src.rico_pipeline import embed
from src.rico_pipeline import extract
from src.rico_pipeline import load
from src.rico_pipeline import audit
from src.rico_pipeline import eval as rico_eval


# ── Default arguments applied to every task 
default_args = {
    "owner": "team-rico",
    "retries": 1,
    "retry_delay": 30,  # seconds
}


# ── DAG definition 
with DAG(
    dag_id="rico_pipeline",
    description="RICO multimodal pipeline: ingest, embed, audit, eval",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule=None,           # manual trigger only — no accidental runs
    catchup=False,
    tags=["rico", "multimodal", "embeddings"],
    params={
        "LIMIT": Param(
            default=5,
            type="integer",
            description="How many RICO screens to process. Use 5 for dev, 50 for demo.",
        )
    },
) as dag:

    # ── Task 1: ingest 
    # Fetch screens from HuggingFace, PUT PNG + JSON to MinIO,
    # insert stub rows into screens_metadata, register pipeline_run.
    t_ingest = PythonOperator(
        task_id="ingest",
        python_callable=ingest.run,
    )

    # ── Task 2: parse 
    # Read view hierarchy JSON from MinIO, extract text elements,
    # update screens_metadata with parsed content.
    t_parse = PythonOperator(
        task_id="parse",
        python_callable=parse.run,
    )

    # ── Task 3a: embed_image 
    # Fetch PNGs from MinIO, embed with CLIP ViT-B-32,
    # insert into screens_embeddings with kind='image'.
    t_embed_image = PythonOperator(
        task_id="embed_image",
        python_callable=embed.run_image,
    )

    # ── Task 3b: embed_text 
    # Build text representation from parsed elements,
    # embed with SBERT all-MiniLM-L6-v2,
    # insert into screens_embeddings with kind='text'.
    t_embed_text = PythonOperator(
        task_id="embed_text",
        python_callable=embed.run_text,
    )

    # ── Task 3c: extract 
    # Send text representation to Ollama LLM,
    # parse structured JSON response,
    # update screens_metadata with extraction_payload + confidence.
    t_extract = PythonOperator(
        task_id="extract",
        python_callable=extract.run,
    )

    # ── Task 4: load 
    # Final load — confirm all rows are present and consistent,
    # update pipeline_runs with row counts.
    t_load = PythonOperator(
        task_id="load",
        python_callable=load.run,
    )

    # ── Task 5: audit 
    # Circuit breaker — check for duplicate
    # (screen_id, model_name, model_version, embedding_kind).
    # FAILS LOUDLY if duplicates found. eval never runs if this fails.
    t_audit = PythonOperator(
        task_id="audit",
        python_callable=audit.run,
    )

    # ── Task 6: eval 
    # Recall@5 self-test. Only runs if audit passed.
    t_eval = PythonOperator(
        task_id="eval",
        python_callable=rico_eval.run,
    )

    # ── Task dependencies (the DAG shape) 
    #
    #   ingest → parse → embed_image ─┐
    #                  → embed_text  ─┤→ load → audit → eval
    #                  → extract    ─┘
    #
    t_ingest >> t_parse >> [t_embed_image, t_embed_text, t_extract] >> t_load >> t_audit >> t_eval 
