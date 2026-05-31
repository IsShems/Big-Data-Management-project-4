# RICO Multimodal Pipeline - Project 4

A production-grade Airflow DAG that ingests RICO Android UI screens,
embeds them with CLIP and SBERT, extracts structured metadata via a
local LLM, and audits every run for data quality.

## What it does

The pipeline runs 7 stages in order:
start → ingest → parse → [embed_image, embed_text, extract] -> load -> audit -> eval -> finish
The three middle stages run in **parallel**. The audit is a circuit
breaker - if duplicates are found, the pipeline halts and eval is skipped.

## How to run

### 1. Prerequisites
- Docker Desktop (with Compose v2)
- 8 GB RAM available for Docker
- Git

### 2. First time setup

Clone the repo and copy the environment file:
```bash
git clone <your-repo-url>
cd Big-Data-Management-project-4
cp .env.example .env
```

Edit `.env` with your own passwords if needed (defaults work fine locally).

### 3. Start the stack

```bash
docker compose --env-file .env up -d
```

Wait ~2 minutes for all services to be healthy. Then open:

| Service      | URL                    | Login              |
|-------------|------------------------|--------------------|
| Airflow UI  | http://localhost:8080  | airflow / airflow  |
| MinIO       | http://localhost:9001  | admin / password123|

### 4. Trigger the DAG

1. Open Airflow UI at http://localhost:8080
2. Find the `rico_pipeline` DAG
3. Click the **Play** button (top right)
4. Set `LIMIT=5` for a quick dev run, `LIMIT=50` for a full demo
5. Click **Trigger**

### 5. Verify results

Run these SQL queries against the `rico` database to verify:

```sql
-- Every run registered
SELECT run_id, status, limit_param, started_at, ended_at
FROM pipeline_runs ORDER BY started_at DESC;

-- Every row is traceable to a run
SELECT screen_id, run_id, source_fingerprint
FROM screens_metadata LIMIT 10;

-- Embeddings per model
SELECT model_name, embedding_kind, COUNT(*)
FROM screens_embeddings
GROUP BY model_name, embedding_kind;

-- Audit history
SELECT run_id, audit_name, passed, created_at
FROM audit_results ORDER BY created_at DESC;

-- Health metrics per run
SELECT run_id, metric_name, metric_value
FROM pipeline_metrics ORDER BY run_id, metric_name;

-- Check traceability fields (git_sha and model versions)
SELECT run_id, git_sha, clip_version, sbert_version, llm_model, status
FROM pipeline_runs ORDER BY started_at DESC LIMIT 3;
```

### 6. Re-run idempotency test

Trigger the DAG again with the same `LIMIT`. Zero new rows should
appear in any destination table — confirmed by:

```sql
SELECT COUNT(*), run_id
FROM screens_metadata
GROUP BY run_id;
```

### 7. Test the audit circuit breaker

Manually inject a duplicate row:

```sql
INSERT INTO screens_embeddings
    (screen_id, model_name, model_version, embedding_kind, vector, run_id)
SELECT screen_id, model_name, model_version, embedding_kind, vector, run_id
FROM screens_embeddings
LIMIT 1;
```

Then trigger the DAG. The `audit` task will fail loudly and `eval`
will be skipped. Check `alerts/slack.log` for the BUZZ BUZZ alert.

---

## Troubleshooting

**Postgres env vars warning on startup**
If you see WARN messages about POSTGRES_USER or MINIO_ACCESS_KEY being blank, make sure you run with:
```bash
docker compose --env-file .env up -d
```

**Airflow not appearing in Ports tab (Codespaces)**
Wait 3-4 minutes after startup. Then manually add port 8080 in the Ports tab and set visibility to Public.

**embed_image or embed_text tasks failing**
Make sure torch and open-clip-torch are installed. The airflow-init container installs them on first run — this takes 5-7 minutes. Check progress with:
```bash
docker compose logs airflow-init 2>&1 | tail -20
```

---

## Project structure
project_4/
├── dags/
│   └── rico_dag.py          # Airflow DAG - orchestration only, no logic
├── src/rico_pipeline/
│   ├── init.py           # Shared exceptions
│   ├── tracing.py            # pipeline_runs table management
│   ├── ingest.py             # HuggingFace -> MinIO + Postgres
│   ├── parse.py              # View hierarchy DFS parser
│   ├── embed.py              # CLIP image + SBERT text embeddings
│   ├── extract.py            # Ollama LLM structured extraction
│   ├── load.py               # Post-load row count verification
│   ├── audit.py              # Duplicate detection circuit breaker
│   ├── metrics.py            # Health + data quality metrics
│   ├── notify.py             # Slack notifications (mock)
│   └── eval.py               # Recall@5 self-test
├── migrations/
│   └── 001_add_traceability.sql  # New tables + columns
├── alerts/                   # Mock Slack output (not committed)
├── .env.example              # Safe to commit - no real secrets
├── docker-compose.yml
├── requirements.txt
└── pyproject.toml
---

## What each metric means

| Metric | Meaning |
|--------|---------|
| `row_count_screens_metadata` | Screens ingested this run |
| `row_count_screens_embeddings` | Embedding vectors written |
| `row_count_screens_review_queue` | Screens flagged for review |
| `pct_non_null_extraction` | % screens with LLM extraction |
| `pct_confidence_gte_0_5` | % extractions above confidence threshold |
| `pct_in_review_queue` | % screens flagged low-confidence |
| `zero_vector_count` | Embeddings with all-zero vector (bug signal) |
| `distinct_app_package_count` | Unique apps processed (sanity check) |

---

## How to read an audit failure

When the audit task fails you will see in Airflow logs:
[audit] FAILED — N duplicate keys found:
screen_id=X model=sbert version=... kind=text count=2
And in `alerts/slack.log`:
And in `alerts/slack.log`:
🚨 AUDIT FAILED | run_id=... | N duplicate keys | eval SKIPPED
To investigate:

```sql
-- See full audit details
SELECT run_id, passed, details, created_at
FROM audit_results
ORDER BY created_at DESC
LIMIT 5;

-- Find the actual duplicates
SELECT screen_id, model_name, model_version, embedding_kind, COUNT(*)
FROM screens_embeddings
GROUP BY screen_id, model_name, model_version, embedding_kind
HAVING COUNT(*) > 1;
```

To fix: delete the duplicate rows, then re-trigger the DAG.
The audit will pass and eval will run normally.

---

## Slack notifications

All notifications are written to `alerts/slack.log` locally.
Three messages are posted per run:

1. **Run started** — run_id, LIMIT, trigger type
2. **Audit failed** — duplicate keys found (CRITICAL - also writes to pager.log)
3. **Run finished** — status, duration, health summary

The webhook URL is stored in the `.env` file and never committed to git.

---

## Definition of done checklist

- [x] `docker compose --env-file .env up -d` brings up all services
- [x] DAG appears in Airflow UI without errors
- [x] LIMIT=5 run populates all tables and creates pipeline_runs row
- [x] Re-running LIMIT=5 produces zero new rows (idempotent)
- [x] Injecting duplicate causes audit to fail and eval to be skipped
- [x] Every row has non-null run_id and source_fingerprint
- [x] End-of-run log shows health summary
- [x] Slack messages appear in alerts/slack.log
- [x] Webhook URL not in git history 
