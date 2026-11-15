import json
from pathlib import Path


def test_json_configuration_is_valid() -> None:
    paths = [
        Path("ingestion/connectors/prices-filepulse.json"),
        Path("ingestion/connectors/hcp-filepulse.json"),
        Path("ingestion/schemas/price-observation.schema.json"),
        Path("ingestion/schemas/hcp-cpi-observation.schema.json"),
        Path("spark/quality/expectations/silver_price_observations.json"),
        Path("dashboards/grafana/dashboards/operations-overview.json"),
    ]
    for path in paths:
        with path.open(encoding="utf-8") as handle:
            assert json.load(handle)


def test_raw_data_is_gitignored() -> None:
    ignored = Path(".gitignore").read_text(encoding="utf-8")
    assert "data/raw/**" in ignored
