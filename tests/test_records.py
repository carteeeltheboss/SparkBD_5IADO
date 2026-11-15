from soukpulse.records import canonicalize, deterministic_id, identity_text


def valid_record() -> dict[str, str]:
    return {
        "observation_date": "2025-01-15",
        "city": "Casablanca",
        "product": "Tomate",
        "product_category": "Légumes",
        "currency": "mad",
        "measurement_unit": "kg",
        "average_price": "6.50",
        "min_price": "6.00",
        "max_price": "7.00",
        "source_system": "fixture",
        "source_record_key": "1",
    }


def test_identity_normalizes_case_and_accents() -> None:
    assert identity_text("  LÉGUMES ") == "legumes"


def test_cross_path_id_is_stable() -> None:
    batch = canonicalize(valid_record(), "batch")
    stream = canonicalize(valid_record(), "stream")
    assert batch.valid and stream.valid
    assert batch.record["observation_id"] == stream.record["observation_id"]
    assert deterministic_id(batch.record) == deterministic_id(stream.record)


def test_invalid_price_is_rejected() -> None:
    row = valid_record()
    row["average_price"] = "-1"
    result = canonicalize(row, "batch")
    assert not result.valid
    assert "average_price must be positive" in result.errors


def test_incompatible_bounds_are_rejected() -> None:
    row = valid_record()
    row["min_price"] = "9"
    result = canonicalize(row, "stream")
    assert not result.valid
    assert "min_price must be <= average_price" in result.errors
