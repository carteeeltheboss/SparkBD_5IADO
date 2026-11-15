.PHONY: setup generate profile slice hcp-ingest hcp-quality hcp-batch hcp-gold hcp-ml \
	hcp-assert test lint compile compose-check core-up processing-up platform-up core-down

setup:
	python -m pip install -e ".[dev,data,quality]"

generate:
	python scripts/generate_synthetic_data.py

profile:
	python scripts/profile_dataset.py data/samples/synthetic_prices.csv --synthetic

slice:
	python scripts/run_local_vertical_slice.py

hcp-ingest:
	python scripts/ingest_hcp_excel.py

hcp-quality:
	python scripts/validate_hcp_quality.py

hcp-batch:
	docker compose exec spark-master /opt/spark/bin/spark-submit /opt/soukpulse/spark/batch/hcp_to_silver.py

hcp-gold:
	docker compose exec spark-master /opt/spark/bin/spark-submit /opt/soukpulse/spark/transformations/build_hcp_gold.py

hcp-ml:
	docker compose exec spark-master /opt/spark/bin/spark-submit /opt/soukpulse/ml/training/train_hcp_cpi.py

hcp-assert:
	docker compose exec spark-master /opt/spark/bin/spark-submit /opt/soukpulse/scripts/hcp_smoke_assertions.py

test:
	python -m pytest

lint:
	python -m ruff check .

compile:
	python -m compileall -q src scripts tests airflow spark ml

compose-check:
	docker compose config --quiet

core-up:
	docker compose --profile core up -d

processing-up:
	docker compose --profile core --profile processing up -d

platform-up:
	docker compose --profile core --profile processing --profile ml --profile orchestration --profile observability up -d

core-down:
	docker compose --profile core --profile processing --profile ml --profile orchestration --profile observability down
