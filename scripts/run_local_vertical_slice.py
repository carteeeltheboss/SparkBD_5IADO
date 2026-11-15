"""Run the dependency-free medallion and Lambda reconciliation demonstration."""

from __future__ import annotations

import json
from pathlib import Path

from soukpulse.local_slice import run


def main() -> None:
    result = run(
        Path("data/samples/synthetic_prices.csv"),
        Path("artifacts/local-slice"),
    )
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
