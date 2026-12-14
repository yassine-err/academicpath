"""Centralized paths and constants for AcademicPath.

Keeps source code, raw small datasets, notebooks, and reports inside the workspace,
while routing Spark temp/shuffle, Parquet layers (Bronze/Silver/Gold), streaming
checkpoints, and SQLite database to ACADEMICPATH_DATA_DIR (defaulting to
F:/AcademicPath_data on this machine when available to avoid C: space limits).
"""

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"

_default_runtime = Path(r"F:\AcademicPath_data") if Path("F:\\").exists() else DATA_DIR
RUNTIME_DATA_DIR = Path(os.environ.get("ACADEMICPATH_DATA_DIR", str(_default_runtime)))

BRONZE_DIR = RUNTIME_DATA_DIR / "bronze"
SILVER_DIR = RUNTIME_DATA_DIR / "silver"
GOLD_DIR = RUNTIME_DATA_DIR / "gold"

STREAMING_DIR = RUNTIME_DATA_DIR / "streaming"
STREAMING_INCOMING_DIR = STREAMING_DIR / "incoming"
STREAMING_PROCESSED_DIR = STREAMING_DIR / "processed"
STREAMING_CHECKPOINT_DIR = STREAMING_DIR / "checkpoint"

SPARK_TMP_DIR = RUNTIME_DATA_DIR / "spark_tmp"

DATABASE_DIR = RUNTIME_DATA_DIR / "database"
DB_PATH = DATABASE_DIR / "academicpath.db"

REPORTS_DIR = PROJECT_ROOT / "reports"
NOTEBOOKS_DIR = PROJECT_ROOT / "notebooks"


def ensure_runtime_dirs() -> None:
    """Create all required runtime data directories."""
    for d in [
        RAW_DIR,
        BRONZE_DIR,
        SILVER_DIR,
        GOLD_DIR,
        STREAMING_INCOMING_DIR,
        STREAMING_PROCESSED_DIR,
        STREAMING_CHECKPOINT_DIR,
        SPARK_TMP_DIR,
        DATABASE_DIR,
        REPORTS_DIR,
    ]:
        d.mkdir(parents=True, exist_ok=True)
