"""Dependency-free Excel (.xlsx / .xls) reader for AcademicPath.

Reads .xlsx files using Python's built-in zipfile + xml.etree.ElementTree
(no openpyxl required) and .xls files via xlrd/pandas when available.
"""

from __future__ import annotations

import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path

import pandas as pd

NS_MAIN = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
NS_REL = "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
NS_PKG_REL = "http://schemas.openxmlformats.org/package/2006/relationships"


def _col_letters_to_index(ref: str) -> int:
    """Convert Excel cell reference like 'AB12' into 0-based column index."""
    letters = "".join(ch for ch in ref if ch.isalpha())
    idx = 0
    for ch in letters:
        idx = idx * 26 + (ord(ch.upper()) - ord("A") + 1)
    return max(0, idx - 1)


def read_xlsx_sheets(path: str | Path) -> dict[str, pd.DataFrame]:
    """Read all sheets from an .xlsx workbook into pandas DataFrames."""
    path = Path(path)
    sheets_out: dict[str, pd.DataFrame] = {}

    with zipfile.ZipFile(path, "r") as zf:
        names = set(zf.namelist())

        # Parse shared strings table if present
        shared_strings: list[str] = []
        if "xl/sharedStrings.xml" in names:
            ss_root = ET.fromstring(zf.read("xl/sharedStrings.xml"))
            for si in ss_root.findall(f"{{{NS_MAIN}}}si"):
                text = "".join(t.text or "" for t in si.iter(f"{{{NS_MAIN}}}t"))
                shared_strings.append(text)

        # Map workbook sheet rIds to sheet XML paths
        wb_root = ET.fromstring(zf.read("xl/workbook.xml"))
        rels_root = ET.fromstring(zf.read("xl/_rels/workbook.xml.rels"))
        rid_to_target: dict[str, str] = {}
        for rel in rels_root.findall(f"{{{NS_PKG_REL}}}Relationship"):
            rid = rel.attrib.get("Id", "")
            target = rel.attrib.get("Target", "").lstrip("/")
            if not target.startswith("xl/"):
                target = f"xl/{target}"
            rid_to_target[rid] = target

        for sheet_el in wb_root.findall(f".//{{{NS_MAIN}}}sheet"):
            sheet_name = sheet_el.attrib.get("name", "Sheet1")
            rid = sheet_el.attrib.get(f"{{{NS_REL}}}id", "")
            target_path = rid_to_target.get(rid)
            if not target_path or target_path not in names:
                continue

            ws_root = ET.fromstring(zf.read(target_path))
            raw_rows: list[list[str | None]] = []
            max_cols = 0

            for row_el in ws_root.findall(f".//{{{NS_MAIN}}}sheetData/{{{NS_MAIN}}}row"):
                row_map: dict[int, str | None] = {}
                for c_el in row_el.findall(f"{{{NS_MAIN}}}c"):
                    ref = c_el.attrib.get("r", "")
                    col_idx = _col_letters_to_index(ref) if ref else (max(row_map.keys(), default=-1) + 1)
                    c_type = c_el.attrib.get("t", "")
                    val: str | None = None

                    if c_type == "inlineStr":
                        is_el = c_el.find(f"{{{NS_MAIN}}}is")
                        if is_el is not None:
                            val = "".join(t.text or "" for t in is_el.iter(f"{{{NS_MAIN}}}t"))
                    else:
                        v_el = c_el.find(f"{{{NS_MAIN}}}v")
                        if v_el is not None and v_el.text is not None:
                            if c_type == "s":
                                idx = int(v_el.text)
                                val = shared_strings[idx] if 0 <= idx < len(shared_strings) else v_el.text
                            else:
                                val = v_el.text

                    row_map[col_idx] = val.strip() if isinstance(val, str) else val
                    if col_idx + 1 > max_cols:
                        max_cols = col_idx + 1

                if row_map:
                    row_list = [row_map.get(i) for i in range(max_cols)]
                    if any(v not in (None, "") for v in row_list):
                        raw_rows.append(row_list)

            if not raw_rows:
                sheets_out[sheet_name] = pd.DataFrame()
                continue

            # Normalize row widths
            raw_rows = [r + [None] * (max_cols - len(r)) for r in raw_rows]

            # Detect actual header row (skip title/banner rows that have mostly empty cells)
            header_idx = 0
            best_non_empty = 0
            for i, r in enumerate(raw_rows[:10]):
                non_empty = sum(1 for v in r if v not in (None, ""))
                if non_empty > best_non_empty:
                    best_non_empty = non_empty
                    header_idx = i
                if non_empty >= 3:
                    header_idx = i
                    break

            headers_raw = raw_rows[header_idx]
            headers: list[str] = []
            seen: dict[str, int] = {}
            for idx, h in enumerate(headers_raw):
                name = str(h).strip() if h not in (None, "") else f"col_{idx}"
                if name in seen:
                    seen[name] += 1
                    name = f"{name}_{seen[name]}"
                else:
                    seen[name] = 0
                headers.append(name)

            data_rows = raw_rows[header_idx + 1 :]
            df = pd.DataFrame(data_rows, columns=headers)
            # Drop completely empty columns
            df = df.dropna(axis=1, how="all")
            sheets_out[sheet_name] = df

    return sheets_out


def read_excel_any(path: str | Path) -> dict[str, pd.DataFrame]:
    """Read all sheets from either .xlsx or .xls file."""
    path = Path(path)
    if path.suffix.lower() == ".xlsx":
        return read_xlsx_sheets(path)
    xl = pd.ExcelFile(path, engine="xlrd")
    return {str(s): pd.read_excel(path, sheet_name=s, engine="xlrd") for s in xl.sheet_names}
