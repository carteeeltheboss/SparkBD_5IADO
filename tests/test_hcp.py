from pathlib import Path

import pandas as pd
import pytest

from pipeline.ingest import (
    observation_id,
    parse_period,
    profile_hcp,
    read_hcp_workbook,
    split_category,
)


def test_hcp_period_and_category_mapping() -> None:
    assert parse_period("Août-2026").strftime("%Y-%m-%d") == "2026-08-01"
    assert parse_period("Févr-2017").strftime("%Y-%m-%d") == "2017-02-01"
    assert split_category("(01) PRODUITS ALIMENTAIRES") == (
        "01",
        "PRODUITS ALIMENTAIRES",
        "division",
    )
    assert split_category("(GR) GENERAL")[2] == "overall"


def test_hcp_identity_is_independent_of_ingestion_path() -> None:
    batch = observation_id("Rabat", "01", "2026-08-01")
    replay = observation_id("Rabat", "01", "2026-08-01")
    assert batch == replay
    assert len(batch) == 64


def test_real_hcp_workbook_profile_when_available() -> None:
    path = Path("data/raw/hcp/i_i4166_data.xlsx")
    if not path.exists():
        pytest.skip("ignored official HCP workbook is not installed")
    report = profile_hcp(read_hcp_workbook(path))
    assert report["row_count"] == 318_304
    assert report["date_min"] == "2017-01-01"
    assert report["date_max"] == "2026-08-01"
    assert report["distinct_months"] == 116
    assert report["duplicate_business_keys"] == 0


@pytest.mark.parametrize("bad_cpi", [126.0, None, -1.0], ids=["conflict", "missing", "negative"])
def test_great_expectations_quarantines_invalid_cpi(tmp_path, monkeypatch, bad_cpi) -> None:
    monkeypatch.setenv("GX_ANALYTICS_ENABLED", "false")
    pytest.importorskip("great_expectations")
    from pipeline import clean

    monkeypatch.setattr(clean, "QUALITY_REPORT", tmp_path / "quality.json")
    row = {
        "observation_id": observation_id("Rabat", "01", "2026-08-01"),
        "observation_date": "2026-08-01",
        "city": "Rabat",
        "category_code": "01",
        "category_label": "Food",
        "category_level": "division",
        "cpi_value": 125.0,
        "index_base_year": 2017,
        "measurement_unit": "INDEX_BASE_100_2017",
        "source_system": "HCP_I4166",
    }
    clean.validate_records(pd.DataFrame([row]))
    invalid = {**row, "cpi_value": bad_cpi}
    if bad_cpi == 126.0:
        records = [row, invalid]
    else:
        records = [invalid]
    with pytest.raises(RuntimeError, match="Great Expectations failed"):
        clean.validate_records(pd.DataFrame(records, dtype=object))
    assert len(pd.read_csv(tmp_path / "hcp_quarantine.csv")) == len(records)
