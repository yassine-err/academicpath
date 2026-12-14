"""Bronze layer ingestion: raw Excel files -> immutable Parquet tables with provenance."""

from __future__ import annotations

import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.config import BRONZE_DIR, RAW_DIR, ensure_runtime_dirs
from src.ingestion.excel_reader import read_excel_any
from src.spark_session import get_spark_session


def _sanitize_col(name: str) -> str:
    """Sanitize Excel column header for Parquet compatibility while preserving meaning."""
    cleaned = name.replace("\n", "_").strip()
    cleaned = re.sub(r"[^\w]+", "_", cleaned, flags=re.UNICODE)
    cleaned = cleaned.strip("_")
    return cleaned or "col"


def ingest_raw_to_bronze(spark: SparkSession | None = None) -> dict[str, int]:
    """Read all raw Excel files in data/raw/ and write Bronze Parquet tables."""
    ensure_runtime_dirs()
    own_spark = spark is None
    if spark is None:
        spark = get_spark_session("AcademicPath-Bronze")

    inv_path = RAW_DIR / "sources_inventory.json"
    inventory = {}
    if inv_path.exists():
        for rec in json.loads(inv_path.read_text(encoding="utf-8")):
            fname = Path(rec["fichier_local"]).name
            inventory[fname] = rec

    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    counts: dict[str, int] = {}

    for path in sorted(RAW_DIR.glob("*.xls*")):
        table_name = path.stem
        sheets = read_excel_any(path)
        if not sheets:
            continue
        # Use first non-empty sheet
        first_sheet_name, pdf = next(iter(sheets.items()))
        if pdf.empty:
            continue

        # Convert everything to clean string in Bronze so no raw value is silently coerced
        pdf_str = pdf.copy()
        new_cols = []
        seen: dict[str, int] = {}
        for col in pdf_str.columns:
            sc = _sanitize_col(str(col))
            if sc in seen:
                seen[sc] += 1
                sc = f"{sc}_{seen[sc]}"
            else:
                seen[sc] = 0
            new_cols.append(sc)
        pdf_str.columns = new_cols

        for c in pdf_str.columns:
            pdf_str[c] = pdf_str[c].where(pdf_str[c].notna(), None)
            pdf_str[c] = pdf_str[c].map(lambda x: str(x).strip() if x is not None else None)

        sdf: DataFrame = spark.createDataFrame(pdf_str)
        meta = inventory.get(path.name, {})
        sdf = (
            sdf.withColumn("_source_id", F.lit(meta.get("id_source", f"RAW-{table_name}")))
            .withColumn("_raw_file", F.lit(path.name))
            .withColumn("_sheet_name", F.lit(first_sheet_name))
            .withColumn("_fiche_url", F.lit(meta.get("fiche_url", "")))
            .withColumn("_ingested_at", F.lit(ingested_at))
        )

        out_dir = BRONZE_DIR / table_name
        sdf.write.mode("overwrite").parquet(str(out_dir))
        row_count = sdf.count()
        counts[table_name] = row_count
        print(f"[BRONZE] {table_name}: {row_count} rows -> {out_dir}")

    if own_spark:
        spark.stop()
    return counts


if __name__ == "__main__":
    ingest_raw_to_bronze()
