"""Small dependency-free vertical slice for fast contract and reconciliation tests."""

from __future__ import annotations

import csv
from collections import defaultdict
from collections.abc import Iterable
from decimal import Decimal
from pathlib import Path
from typing import Any

from soukpulse.records import canonicalize, stable_json


def _write_jsonl(path: Path, records: Iterable[dict[str, Any]]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("w", encoding="utf-8", newline="\n") as handle:
        for record in records:
            handle.write(stable_json(record) + "\n")
            count += 1
    return count


def run(input_path: Path, output_root: Path) -> dict[str, int]:
    with input_path.open("r", encoding="utf-8-sig", newline="") as handle:
        raw_rows = list(csv.DictReader(handle))

    # The same fixture deliberately traverses both Lambda paths.
    bronze_batch = [{**row, "ingestion_path": "batch"} for row in raw_rows]
    bronze_stream = [{**row, "ingestion_path": "stream"} for row in raw_rows]
    _write_jsonl(output_root / "bronze" / "batch.jsonl", bronze_batch)
    _write_jsonl(output_root / "bronze" / "stream.jsonl", bronze_stream)

    accepted: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    for raw in [*bronze_batch, *bronze_stream]:
        result = canonicalize(raw, raw["ingestion_path"])
        if result.valid and result.record is not None:
            accepted.append(result.record)
        else:
            rejected.append({"raw": raw, "errors": result.errors})

    # Cross-path reconciliation: same observation ID appears once in Silver/Gold.
    reconciled: dict[str, dict[str, Any]] = {}
    for record in sorted(accepted, key=lambda item: (item["ingested_at"], item["ingestion_path"])):
        reconciled.setdefault(record["observation_id"], record)

    silver = list(reconciled.values())
    _write_jsonl(output_root / "silver" / "observations.jsonl", silver)
    _write_jsonl(output_root / "silver" / "invalid.jsonl", rejected)

    groups: dict[tuple[str, str, str, str], list[Decimal]] = defaultdict(list)
    for record in silver:
        month = record["observation_date"][:7]
        key = (month, record["city"], record["product"], record["measurement_unit"])
        groups[key].append(Decimal(record["average_price"]))

    gold: list[dict[str, Any]] = []
    for (month, city, product, unit), prices in sorted(groups.items()):
        gold.append(
            {
                "month": month,
                "city": city,
                "product": product,
                "measurement_unit": unit,
                "currency": "MAD",
                "average_price": str(sum(prices) / len(prices)),
                "observation_count": len(prices),
            }
        )
    _write_jsonl(output_root / "gold" / "monthly_prices.jsonl", gold)
    return {
        "input_rows": len(raw_rows),
        "bronze_rows": len(bronze_batch) + len(bronze_stream),
        "accepted_before_reconciliation": len(accepted),
        "invalid_path_records": len(rejected),
        "silver_unique_rows": len(silver),
        "gold_groups": len(gold),
    }
