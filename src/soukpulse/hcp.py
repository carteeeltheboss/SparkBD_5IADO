"""HCP I4166 workbook mapping and deterministic CPI observation identity."""

from __future__ import annotations

import hashlib
import re
from pathlib import Path
from typing import Any

import pandas as pd

SOURCE_SYSTEM = "HCP_I4166"
INDEX_BASE_YEAR = 2017
UNIT = "INDEX_BASE_100_2017"
MONTHS = {
    "janv": 1,
    "fevr": 2,
    "mars": 3,
    "avr": 4,
    "mai": 5,
    "juin": 6,
    "juill": 7,
    "aout": 8,
    "sept": 9,
    "oct": 10,
    "nov": 11,
    "dec": 12,
}


def _ascii_key(value: Any) -> str:
    import unicodedata

    text = unicodedata.normalize("NFKD", str(value).strip().casefold())
    return "".join(char for char in text if not unicodedata.combining(char))


def parse_period(value: Any) -> pd.Timestamp:
    """Parse the French abbreviated month labels used by the HCP workbook."""
    match = re.fullmatch(r"\s*([^-]+)-(\d{4})\s*", str(value))
    if not match:
        raise ValueError(f"invalid HCP period label: {value!r}")
    month_key = _ascii_key(match.group(1)).rstrip(".")
    if month_key not in MONTHS:
        raise ValueError(f"unknown French month in HCP period: {value!r}")
    return pd.Timestamp(int(match.group(2)), MONTHS[month_key], 1)


def split_category(value: Any) -> tuple[str, str, str]:
    text = " ".join(str(value).split())
    match = re.fullmatch(r"\(([^)]+)\)\s*(.+)", text)
    if not match:
        raise ValueError(f"invalid HCP category label: {value!r}")
    code, label = match.group(1).strip(), match.group(2).strip()
    level = (
        "overall"
        if code == "GR"
        else {2: "division", 3: "group", 4: "class"}.get(len(code), "other")
    )
    return code, label, level


def observation_id(city: str, category_code: str, observation_date: str) -> str:
    identity = "|".join(
        (
            SOURCE_SYSTEM.casefold(),
            _ascii_key(city),
            category_code.casefold(),
            observation_date,
            UNIT,
        )
    )
    return hashlib.sha256(identity.encode("utf-8")).hexdigest()


def read_metadata(path: Path) -> dict[str, str]:
    frame = pd.read_excel(path, sheet_name="Metadata", header=None, dtype=str)
    return {
        str(key).strip(): str(value).strip()
        for key, value in frame.iloc[:, :2].itertuples(index=False)
    }


def read_hcp_workbook(path: Path) -> pd.DataFrame:
    """Return one typed row per city/category/month without modifying the source."""
    wide = pd.read_excel(path, sheet_name="Data", header=1)
    if wide.shape[1] < 3:
        raise ValueError("HCP Data sheet must contain two dimensions and at least one period")
    city_column, category_column = wide.columns[:2]
    periods = list(wide.columns[2:])
    parsed_periods = {period: parse_period(period) for period in periods}

    long = wide.melt(
        id_vars=[city_column, category_column],
        value_vars=periods,
        var_name="source_period",
        value_name="cpi_value",
    ).rename(columns={city_column: "city", category_column: "source_category"})
    categories = long["source_category"].map(split_category)
    long[["category_code", "category_label", "category_level"]] = pd.DataFrame(
        categories.tolist(), index=long.index
    )
    long["observation_date"] = long["source_period"].map(parsed_periods).dt.strftime("%Y-%m-%d")
    long["cpi_value"] = pd.to_numeric(long["cpi_value"], errors="coerce")
    long["city"] = long["city"].astype(str).str.strip()
    long["source_system"] = SOURCE_SYSTEM
    long["source_record_key"] = (
        long["city"] + "|" + long["category_code"] + "|" + long["observation_date"]
    )
    long["observation_id"] = [
        observation_id(city, code, date)
        for city, code, date in long[["city", "category_code", "observation_date"]].itertuples(
            index=False
        )
    ]
    long["index_base_year"] = INDEX_BASE_YEAR
    long["measurement_unit"] = UNIT
    long["provenance"] = "HCP data.gov.ma dataset I4166; Division des Indices Statistiques"
    return long[
        [
            "observation_id",
            "observation_date",
            "city",
            "category_code",
            "category_label",
            "category_level",
            "cpi_value",
            "index_base_year",
            "measurement_unit",
            "source_system",
            "source_record_key",
            "source_period",
            "source_category",
            "provenance",
        ]
    ].sort_values(["observation_date", "city", "category_code"], ignore_index=True)


def profile_hcp(frame: pd.DataFrame) -> dict[str, Any]:
    key = ["city", "category_code", "observation_date"]
    return {
        "row_count": int(len(frame)),
        "columns": list(frame.columns),
        "date_min": str(frame["observation_date"].min()),
        "date_max": str(frame["observation_date"].max()),
        "distinct_months": int(frame["observation_date"].nunique()),
        "distinct_cities_including_national": int(frame["city"].nunique()),
        "cities": sorted(frame["city"].unique().tolist()),
        "distinct_category_codes": int(frame["category_code"].nunique()),
        "category_levels": {
            str(name): int(count) for name, count in frame["category_level"].value_counts().items()
        },
        "missing_by_column": {name: int(value) for name, value in frame.isna().sum().items()},
        "duplicate_business_keys": int(frame.duplicated(key).sum()),
        "duplicate_observation_ids": int(frame.duplicated("observation_id").sum()),
        "cpi_min": float(frame["cpi_value"].min()),
        "cpi_max": float(frame["cpi_value"].max()),
        "non_positive_cpi": int((frame["cpi_value"] <= 0).sum()),
        "series_count": int(frame[["city", "category_code"]].drop_duplicates().shape[0]),
        "months_per_series_min": int(
            frame.groupby(["city", "category_code"])["observation_date"].nunique().min()
        ),
        "months_per_series_max": int(
            frame.groupby(["city", "category_code"])["observation_date"].nunique().max()
        ),
    }
