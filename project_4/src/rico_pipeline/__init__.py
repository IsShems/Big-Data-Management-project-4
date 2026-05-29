"""
rico_pipeline — RICO multimodal pipeline modules.

Each module exposes a single run() function that the DAG calls.
Business logic lives here, not in the DAG file.
"""

class PipelineError(Exception):
    """Raised when a pipeline stage fails unrecoverably."""

class AuditFailedError(Exception):
    """Raised by the audit task when duplicates are found. Halts the pipeline."""