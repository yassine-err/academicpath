"""Inspect all raw Excel files in data/raw/ to document sheets, schemas, nulls, and duplicates."""

from __future__ import annotations

import json
import sys
from pathlib import Path

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.ingestion.excel_reader import read_excel_any


def inspect_all(project_root: Path | None = None) -> dict:
    if project_root is None:
        project_root = PROJECT_ROOT

    raw_dir = project_root / "data" / "raw"
    summary: dict[str, dict] = {}

    for path in sorted(raw_dir.glob("*.xls*")):
        print(f"\n==================== {path.name} ====================")
        try:
            sheets = read_excel_any(path)
        except Exception as exc:
            print(f"  ERROR opening {path.name}: {exc}")
            summary[path.name] = {"error": str(exc)}
            continue

        file_info = {"sheets": {}}
        for sheet, df in sheets.items():
            nulls = {str(k): int(v) for k, v in df.isna().sum().items()}
            dups = int(df.duplicated().sum()) if not df.empty else 0
            print(f"  Sheet '{sheet}': shape={df.shape}, duplicates={dups}")
            print(f"  Columns: {[str(c) for c in df.columns]}")
            print(f"  Nulls: {nulls}")
            print("  Head(3):")
            if not df.empty:
                print(df.head(3).to_string())
            file_info["sheets"][sheet] = {
                "rows": int(df.shape[0]),
                "cols": int(df.shape[1]),
                "columns": [str(c) for c in df.columns],
                "nulls": nulls,
                "duplicates": dups,
            }
        summary[path.name] = file_info

    out_path = project_root / "reports" / "raw_schema_inspection.json"
    out_path.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"\nSaved inspection summary to {out_path}")
    return summary


if __name__ == "__main__":
    inspect_all()
