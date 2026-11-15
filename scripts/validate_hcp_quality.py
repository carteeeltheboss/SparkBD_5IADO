"""Execute Great Expectations against canonical HCP observations and emit an audit report."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

import great_expectations as gx
import pandas as pd


def validate(input_path: Path, report_path: Path, silver_path: Path, quarantine_path: Path) -> bool:
    os.environ.setdefault("GX_ANALYTICS_ENABLED", "false")
    frame = pd.read_csv(input_path, dtype={"category_code": str, "index_base_year": int})
    required = [
        "observation_id",
        "observation_date",
        "city",
        "category_code",
        "category_label",
        "category_level",
        "cpi_value",
        "measurement_unit",
        "source_system",
    ]
    missing_required = frame[required].isna().any(axis=1)
    invalid = (
        missing_required
        | ~frame["observation_date"].astype(str).str.fullmatch(r"\d{4}-\d{2}-01")
        | pd.to_numeric(frame["cpi_value"], errors="coerce").isna()
        | (pd.to_numeric(frame["cpi_value"], errors="coerce") <= 0)
        | ~frame["category_level"].isin(["overall", "division", "group", "class"])
        | ~frame["measurement_unit"].eq("INDEX_BASE_100_2017")
        | ~frame["source_system"].eq("HCP_I4166")
        | frame.duplicated("observation_id", keep=False)
    )
    silver_path.parent.mkdir(parents=True, exist_ok=True)
    quarantine_path.parent.mkdir(parents=True, exist_ok=True)
    frame.loc[~invalid].to_csv(silver_path, index=False, encoding="utf-8")
    frame.loc[invalid].assign(quality_error="HCP canonical quality rule failed").to_csv(
        quarantine_path, index=False, encoding="utf-8"
    )
    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_pandas(name="hcp_i4166_source")
    asset = source.add_dataframe_asset(name="hcp_i4166_canonical")
    batch = asset.add_batch_definition_whole_dataframe("all_rows")
    suite = gx.ExpectationSuite(name="hcp_i4166_bronze_to_silver")
    for column in required:
        suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(column=column))
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToMatchRegex(
            column="observation_date", regex=r"^\d{4}-\d{2}-01$"
        )
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeBetween(
            column="cpi_value", min_value=0, strict_min=True
        )
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeInSet(
            column="category_level", value_set=["overall", "division", "group", "class"]
        )
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeInSet(
            column="measurement_unit", value_set=["INDEX_BASE_100_2017"]
        )
    )
    suite.add_expectation(
        gx.expectations.ExpectColumnValuesToBeInSet(column="source_system", value_set=["HCP_I4166"])
    )
    suite.add_expectation(gx.expectations.ExpectColumnValuesToBeUnique(column="observation_id"))
    context.suites.add(suite)
    definition = gx.ValidationDefinition(name="hcp_i4166_validation", data=batch, suite=suite)
    context.validation_definitions.add(definition)
    result = definition.run(batch_parameters={"dataframe": frame})
    rendered = result.to_json_dict()
    rendered["input_path"] = str(input_path)
    rendered["row_count"] = len(frame)
    rendered["accepted_row_count"] = int((~invalid).sum())
    rendered["quarantined_row_count"] = int(invalid.sum())
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(
        json.dumps(rendered, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    return bool(result.success)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--input", type=Path, default=Path("data/generated/hcp/hcp_i4166_canonical.csv")
    )
    parser.add_argument(
        "--report", type=Path, default=Path("reports/quality/hcp_i4166_validation.json")
    )
    parser.add_argument(
        "--silver", type=Path, default=Path("data/generated/hcp/hcp_i4166_silver.csv")
    )
    parser.add_argument(
        "--quarantine", type=Path, default=Path("data/generated/hcp/hcp_i4166_quarantine.csv")
    )
    args = parser.parse_args()
    if not validate(args.input, args.report, args.silver, args.quarantine):
        raise SystemExit("Great Expectations validation failed; Silver promotion is blocked")
    print(f"Great Expectations validation passed: {args.report}")


if __name__ == "__main__":
    main()
