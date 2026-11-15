"""Dependency-light dataset profiling used by the data-feasibility gate."""

from __future__ import annotations

import csv
import hashlib
import json
from collections import Counter
from collections.abc import Iterable
from pathlib import Path
from typing import Any


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def _read_rows(path: Path) -> tuple[list[str], Iterable[dict[str, Any]]]:
    suffix = path.suffix.lower()
    if suffix == ".csv":
        handle = path.open("r", encoding="utf-8-sig", newline="")
        sample = handle.read(8192)
        handle.seek(0)
        try:
            dialect = csv.Sniffer().sniff(sample, delimiters=",;\t|")
        except csv.Error:
            dialect = csv.excel
        reader = csv.DictReader(handle, dialect=dialect)
        return list(reader.fieldnames or []), _closing_iterator(reader, handle)

    if suffix in {".xlsx", ".parquet"}:
        try:
            import pandas as pd
        except ImportError as exc:
            raise RuntimeError('Install data readers with: pip install -e ".[data]"') from exc
        frame = pd.read_excel(path) if suffix == ".xlsx" else pd.read_parquet(path)
        return [str(column) for column in frame.columns], frame.to_dict(orient="records")
    raise ValueError(f"unsupported format {suffix}; expected .csv, .xlsx, or .parquet")


def _closing_iterator(reader: Iterable[dict[str, Any]], handle: Any) -> Iterable[dict[str, Any]]:
    try:
        yield from reader
    finally:
        handle.close()


def profile(path: Path, synthetic: bool = False) -> dict[str, Any]:
    columns, rows = _read_rows(path)
    missing = Counter({column: 0 for column in columns})
    distinct: dict[str, set[str]] = {column: set() for column in columns}
    exact_rows: Counter[str] = Counter()
    row_count = 0

    for row in rows:
        row_count += 1
        normalized = {column: str(row.get(column, "") or "").strip() for column in columns}
        for column, value in normalized.items():
            if not value:
                missing[column] += 1
            if len(distinct[column]) <= 100_000:
                distinct[column].add(value)
        exact_rows[json.dumps(normalized, sort_keys=True, ensure_ascii=False)] += 1

    canonical_candidates = {
        name: len(distinct[name] - {""})
        for name in ("observation_date", "product", "city", "measurement_unit")
        if name in distinct
    }
    return {
        "classification": "SYNTHETIC DEVELOPMENT DATA" if synthetic else "UNVERIFIED SOURCE DATA",
        "path": str(path),
        "size_bytes": path.stat().st_size,
        "sha256": sha256_file(path),
        "row_count": row_count,
        "columns": columns,
        "missing_by_column": dict(missing),
        "distinct_by_column": {name: len(values - {""}) for name, values in distinct.items()},
        "canonical_coverage": canonical_candidates,
        "exact_duplicate_rows": sum(count - 1 for count in exact_rows.values() if count > 1),
        "license_verified": False,
        "provenance_verified": synthetic,
        "forecasting_gate": "NOT_ASSESSED_SYNTHETIC" if synthetic else "REQUIRES_MAPPING_REVIEW",
    }
