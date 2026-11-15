from pathlib import Path

import pytest

from soukpulse.hcp import (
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
