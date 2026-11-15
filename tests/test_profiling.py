from pathlib import Path

from soukpulse.profiling import profile


def test_synthetic_profile() -> None:
    result = profile(Path("data/samples/synthetic_prices.csv"), synthetic=True)
    assert result["classification"] == "SYNTHETIC DEVELOPMENT DATA"
    assert result["row_count"] == 74
    assert result["distinct_by_column"]["city"] == 3
    assert result["license_verified"] is False
