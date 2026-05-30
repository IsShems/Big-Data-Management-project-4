"""
RICO Multimodal Pipeline DAG
-----------------------------
ingest → parse → [embed_image, embed_text, extract] → load → audit → eval

LIMIT param controls screen count (5 for dev, 50 for demo).
run_id is created at start and passed to every task via XCom.
"""
from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models.param import Param

from src.rico_pipeline import tracing, notify
from src.rico_pipeline import ingest, parse, embed, extract, load, audit
from src.rico_pipeline import eval as rico_eval
from src.rico_pipeline import metrics


def _start_run(**context):
    """Register this run in pipeline_runs, post Slack started."""
    dag_run_id = context["run_id"]
    limit      = int(context["params"]["LIMIT"])
    run_id     = tracing.start_run(dag_run_id, limit)
    notify.run_started(run_id, limit)
    print(f"[DAG] run_id={run_id}")
    return run_id   # stored in XCom automatically


def _finish_run(**context):
    """Mark run succeeded, collect metrics, post Slack finished."""
    run_id = context["ti"].xcom_pull(task_ids="start_run")
    tracing.finish_run(run_id, "succeeded")
    metrics.run(**context)
    notify.run_finished(run_id, "succeeded", 0, "pipeline completed")


default_args = {
    "owner": "rico-pipeline",
    "retries": 1,
    "retry_delay": 30,
}

with DAG(
    dag_id="rico_pipeline",
    description="RICO multimodal pipeline: ingest, embed, audit, eval",
    default_args=default_args,
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["rico", "multimodal", "embeddings"],
    params={
        "LIMIT": Param(
            default=5,
            type="integer",
            description="Screens to process. 5=dev, 50=demo.",
        )
    },
) as dag:

    t_start = PythonOperator(task_id="start_run",   python_callable=_start_run)
    t_ingest = PythonOperator(task_id="ingest",      python_callable=ingest.run)
    t_parse  = PythonOperator(task_id="parse",       python_callable=parse.run)
    t_embed_image = PythonOperator(task_id="embed_image", python_callable=embed.run_image)
    t_embed_text  = PythonOperator(task_id="embed_text",  python_callable=embed.run_text)
    t_extract     = PythonOperator(task_id="extract",     python_callable=extract.run)
    t_load   = PythonOperator(task_id="load",        python_callable=load.run)
    t_audit  = PythonOperator(task_id="audit",       python_callable=audit.run)
    t_eval   = PythonOperator(task_id="eval",        python_callable=rico_eval.run)
    t_finish = PythonOperator(task_id="finish_run",  python_callable=_finish_run)

    # DAG shape:
    # start → ingest → parse → [embed_image, embed_text, extract]
    #       → load → audit → eval → finish
    t_start >> t_ingest >> t_parse
    t_parse >> [t_embed_image, t_embed_text, t_extract]
    [t_embed_image, t_embed_text, t_extract] >> t_load
    t_load >> t_audit >> t_eval >> t_finish