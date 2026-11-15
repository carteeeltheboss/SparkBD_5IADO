"""Normalize the official HCP I4166 Excel workbooks into batch CSV and replay JSONL."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from soukpulse.hcp import profile_hcp, read_hcp_workbook, read_metadata
from soukpulse.profiling import sha256_file


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", type=Path, default=Path("data/raw/hcp/i_i4166_data.xlsx"))
    parser.add_argument("--metadata", type=Path, default=Path("data/raw/hcp/i_i4166_metadata.xlsx"))
    parser.add_argument("--output-dir", type=Path, default=Path("data/generated/hcp"))
    parser.add_argument(
        "--replay-output",
        type=Path,
        default=Path("data/replay/hcp/incoming/hcp_i4166_replay.csv"),
    )
    args = parser.parse_args()
    if not args.data.is_file() or not args.metadata.is_file():
        raise FileNotFoundError("both HCP data and metadata workbooks are required")

    frame = read_hcp_workbook(args.data)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    csv_path = args.output_dir / "hcp_i4166_canonical.csv"
    profile_path = args.output_dir / "hcp_i4166_profile.json"
    frame.assign(replay_classification="HISTORICAL_BATCH").to_csv(
        csv_path, index=False, encoding="utf-8"
    )
    args.replay_output.parent.mkdir(parents=True, exist_ok=True)
    frame.assign(replay_classification="HISTORICAL_REPLAY").to_csv(
        args.replay_output, index=False, encoding="utf-8"
    )

    report = {
        **profile_hcp(frame),
        "data_workbook": str(args.data),
        "data_sha256": sha256_file(args.data),
        "metadata_workbook": str(args.metadata),
        "metadata_sha256": sha256_file(args.metadata),
        "metadata": read_metadata(args.metadata),
        "batch_output": str(csv_path),
        "replay_output": str(args.replay_output),
    }
    profile_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
