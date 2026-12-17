"""HTTP API layer for DatasetPipeline (FastAPI wrapper over the existing services).

This package is additive: it imports ``ingestion`` / ``schema_probe`` /
``dataset_catalog`` as-is and never modifies them.
"""

__all__ = ["create_app"]

from .app import create_app  # noqa: E402
