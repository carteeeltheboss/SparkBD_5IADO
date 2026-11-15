from pathlib import Path

from soukpulse.local_slice import run


def test_reconciliation_prevents_cross_path_double_counting(tmp_path: Path) -> None:
    result = run(Path("data/samples/synthetic_prices.csv"), tmp_path)
    assert result == {
        "input_rows": 74,
        "bronze_rows": 148,
        "accepted_before_reconciliation": 144,
        "invalid_path_records": 4,
        "silver_unique_rows": 72,
        "gold_groups": 72,
    }
    assert (tmp_path / "gold" / "monthly_prices.jsonl").is_file()
