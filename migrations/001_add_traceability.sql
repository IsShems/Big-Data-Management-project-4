-- Migration 001: Add traceability, audit, and metrics tables
-- Run once against the rico database before the first DAG run.

\c rico

--  1. pipeline_runs
-- Every DAG run registers itself here first.
-- All destination rows carry a run_id FK back to this table.
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    dag_run_id      TEXT NOT NULL,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ended_at        TIMESTAMPTZ,
    status          TEXT NOT NULL DEFAULT 'running'
                        CHECK (status IN ('running','succeeded','failed','paused-by-audit')),
    limit_param     INTEGER NOT NULL,
    git_sha         TEXT,
    clip_version    TEXT,
    sbert_version   TEXT,
    llm_model       TEXT,
    prompt_version  TEXT
);

--  2. audit_results
-- Stores the result of every audit task so audit history is queryable.
CREATE TABLE IF NOT EXISTS audit_results (
    id          BIGSERIAL PRIMARY KEY,
    run_id      UUID NOT NULL REFERENCES pipeline_runs(run_id),
    audit_name  TEXT NOT NULL,
    passed      BOOLEAN NOT NULL,
    details     JSONB,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

--  3. pipeline_metrics 
-- One row per metric per run. Plot across runs to see health trends.
CREATE TABLE IF NOT EXISTS pipeline_metrics (
    id          BIGSERIAL PRIMARY KEY,
    run_id      UUID NOT NULL REFERENCES pipeline_runs(run_id),
    metric_name TEXT NOT NULL,
    metric_value DOUBLE PRECISION,
    metric_text TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

--  4. traceability columns to existing tables
-- run_id: which pipeline run wrote this row
-- source_fingerprint: SHA-256 of the input bytes (PNG or text)

ALTER TABLE screens_metadata
    ADD COLUMN IF NOT EXISTS run_id             UUID REFERENCES pipeline_runs(run_id),
    ADD COLUMN IF NOT EXISTS source_fingerprint TEXT;

ALTER TABLE screens_embeddings
    ADD COLUMN IF NOT EXISTS run_id             UUID REFERENCES pipeline_runs(run_id),
    ADD COLUMN IF NOT EXISTS source_fingerprint TEXT;

ALTER TABLE screens_review_queue
    ADD COLUMN IF NOT EXISTS run_id             UUID REFERENCES pipeline_runs(run_id); 
