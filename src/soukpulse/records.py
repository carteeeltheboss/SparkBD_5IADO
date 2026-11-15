"""Canonicalization, validation, and deterministic identity for price observations."""

from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any

CANONICAL_FIELDS = (
    "observation_date",
    "city",
    "product",
    "product_category",
    "currency",
    "measurement_unit",
    "average_price",
    "min_price",
    "max_price",
    "source_system",
    "source_record_key",
)


def normalize_text(value: Any) -> str:
    """Return stable human-readable text without destroying accents."""
    text = unicodedata.normalize("NFKC", str(value or "")).strip()
    return re.sub(r"\s+", " ", text)


def identity_text(value: Any) -> str:
    """Return a case/diacritic-insensitive representation used only for identity."""
    normalized = unicodedata.normalize("NFKD", normalize_text(value).casefold())
    return "".join(char for char in normalized if not unicodedata.combining(char))


def parse_decimal(value: Any) -> Decimal | None:
    if value is None or normalize_text(value) == "":
        return None
    try:
        return Decimal(normalize_text(value).replace(",", "."))
    except InvalidOperation as exc:
        raise ValueError(f"not a decimal: {value!r}") from exc


def parse_date(value: Any) -> date:
    try:
        return date.fromisoformat(normalize_text(value))
    except ValueError as exc:
        raise ValueError(f"not an ISO date: {value!r}") from exc


def deterministic_id(record: Mapping[str, Any]) -> str:
    """Create the cross-path business key; callers must canonicalize first."""
    components = (
        identity_text(record.get("source_system")),
        identity_text(record.get("source_record_key")),
        normalize_text(record.get("observation_date")),
        identity_text(record.get("city")),
        identity_text(record.get("product")),
        identity_text(record.get("measurement_unit")),
        identity_text(record.get("currency")),
        normalize_text(record.get("average_price")),
    )
    return hashlib.sha256("|".join(components).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class ValidationResult:
    valid: bool
    record: dict[str, Any] | None
    errors: tuple[str, ...]


def canonicalize(raw: Mapping[str, Any], ingestion_path: str) -> ValidationResult:
    """Validate a row that has already been explicitly mapped to canonical names."""
    errors: list[str] = []
    if ingestion_path not in {"batch", "stream"}:
        errors.append("ingestion_path must be batch or stream")

    cleaned: dict[str, Any] = {field: normalize_text(raw.get(field)) for field in CANONICAL_FIELDS}

    try:
        parsed_date = parse_date(raw.get("observation_date"))
        cleaned["observation_date"] = parsed_date.isoformat()
    except ValueError as exc:
        errors.append(str(exc))

    for field in ("city", "product", "measurement_unit", "source_system"):
        if not cleaned[field]:
            errors.append(f"{field} is required")

    cleaned["currency"] = cleaned["currency"].upper()
    if not cleaned["currency"]:
        errors.append("currency is required")

    decimals: dict[str, Decimal | None] = {}
    for field in ("average_price", "min_price", "max_price"):
        try:
            decimals[field] = parse_decimal(raw.get(field))
            cleaned[field] = str(decimals[field]) if decimals[field] is not None else None
        except ValueError as exc:
            decimals[field] = None
            errors.append(f"{field} {exc}")

    average = decimals["average_price"]
    minimum = decimals["min_price"]
    maximum = decimals["max_price"]
    if average is None:
        errors.append("average_price is required")
    elif average <= 0:
        errors.append("average_price must be positive")
    if minimum is not None and average is not None and minimum > average:
        errors.append("min_price must be <= average_price")
    if maximum is not None and average is not None and maximum < average:
        errors.append("max_price must be >= average_price")
    if minimum is not None and maximum is not None and minimum > maximum:
        errors.append("min_price must be <= max_price")

    if errors:
        return ValidationResult(False, None, tuple(errors))

    cleaned["ingestion_path"] = ingestion_path
    cleaned["ingested_at"] = datetime.now(UTC).isoformat()
    cleaned["observation_id"] = deterministic_id(cleaned)
    cleaned["provenance"] = normalize_text(raw.get("provenance"))
    cleaned["data_classification"] = normalize_text(raw.get("data_classification"))
    return ValidationResult(True, cleaned, ())


def stable_json(record: Mapping[str, Any]) -> str:
    return json.dumps(record, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
