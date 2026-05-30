"""
notify.py — Slack notifications (mock file-based).

Posts to alerts/slack.log at three moments:
  1. run_started  — run_id, LIMIT, trigger type
  2. audit_failed — duplicate keys, run_id
  3. run_finished — final status, duration, summary

A failed Slack post must NEVER fail the pipeline.
Always wrapped in try/except.
"""
from __future__ import annotations

import os
from datetime import datetime
from pathlib import Path


SLACK_LOG  = Path(os.environ.get("SLACK_MOCK_PATH", "/opt/airflow/alerts/slack.log"))
PAGER_LOG  = Path(os.environ.get("PAGER_LOG_PATH",  "/opt/airflow/alerts/pager.log"))

# ANSI colors for terminal readability
_RED    = "\033[31m"
_GREEN  = "\033[32m"
_YELLOW = "\033[33m"
_RESET  = "\033[0m"


def _post(message: str, severity: str = "INFO") -> None:
    """Write to slack.log. CRITICAL also writes to pager.log. Never raises."""
    try:
        SLACK_LOG.parent.mkdir(parents=True, exist_ok=True)
        ts    = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        color = {"CRITICAL": _RED, "WARNING": _YELLOW, "INFO": _GREEN}.get(severity, _GREEN)
        line  = f"[{ts}] {color}{severity} #pipeline-alerts | {message}{_RESET}\n"

        with open(SLACK_LOG, "a") as f:
            f.write(line)

        if severity == "CRITICAL":
            with open(PAGER_LOG, "a") as f:
                f.write(f"*BUZZ BUZZ* [{ts}] {message}\n")

    except Exception as e:
        print(f"[notify] Slack post failed (non-fatal): {e}")


def run_started(run_id: str, limit: int, trigger: str = "manual") -> None:
    """Post run started message."""
    _post(
        f"🚀 RUN STARTED | run_id={run_id} | LIMIT={limit} | trigger={trigger}",
        severity="INFO",
    )


def audit_failed(run_id: str, duplicate_keys: list) -> None:
    """
    Post audit failure — most important message.
    On-call engineer must know from this alone whether to wake up.
    """
    count = len(duplicate_keys)
    keys  = [
        f"screen_id={d['screen_id']} kind={d['embedding_kind']}"
        for d in duplicate_keys[:5]   # show first 5 max
    ]
    _post(
        f"🚨 AUDIT FAILED | run_id={run_id} | "
        f"{count} duplicate keys | "
        f"first offenders: {keys} | "
        f"eval SKIPPED — bad data NOT propagated",
        severity="CRITICAL",
    )


def run_finished(
    run_id: str,
    status: str,
    duration_seconds: float,
    summary: str,
) -> None:
    """Post run finished message."""
    icon     = "✅" if status == "succeeded" else "❌"
    severity = "INFO" if status == "succeeded" else "CRITICAL"
    _post(
        f"{icon} RUN FINISHED | run_id={run_id} | "
        f"status={status} | "
        f"duration={duration_seconds:.1f}s | "
        f"{summary}",
        severity=severity,
    ) 
