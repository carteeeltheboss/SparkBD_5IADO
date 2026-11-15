# Runbook local — Windows + Docker Desktop/WSL2

## Pré-requis

- Docker Desktop démarré avec le backend WSL2, 6 Go RAM minimum pour le profil core + processing.
- Python 3.11 et Java 17 pour les contrôles locaux.
- Ports libres : 29092, 8083, 9000, 9001, 7077, 8080; 9090/3000 pour l'observabilité.

## Initialisation et test local rapide

```powershell
Copy-Item .env.example .env
py -m venv .venv
Set-ExecutionPolicy -Scope Process Bypass
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
python scripts/generate_synthetic_data.py
python scripts/profile_dataset.py data/samples/synthetic_prices.csv --synthetic `
  --output reports/profiles/synthetic.json
python scripts/run_local_vertical_slice.py
python -m pytest
docker compose config --quiet
```

## Cœur Kafka/MinIO et rejeu Kafka Connect

```powershell
docker compose --profile core up -d --build
docker compose --profile core ps
Invoke-RestMethod http://localhost:8083/connector-plugins
Invoke-RestMethod -Method Post -ContentType 'application/json' `
  -InFile ingestion/connectors/prices-filepulse.json `
  -Uri http://localhost:8083/connectors
New-Item -ItemType Directory -Force data/replay/incoming | Out-Null
Copy-Item data/samples/synthetic_prices.csv `
  "data/replay/incoming/prices-$(Get-Date -Format yyyyMMddHHmmss).csv"
Invoke-RestMethod http://localhost:8083/connectors/soukpulse-price-replay/status
```

## Spark streaming puis batch/Gold

Le streaming attend indéfiniment; lancez-le dans un deuxième terminal, puis copiez le fichier de rejeu.

```powershell
docker compose --profile core --profile processing up -d
docker compose exec spark-master /opt/spark/bin/spark-submit `
  /opt/soukpulse/spark/streaming/kafka_to_bronze.py
```

Pour un fichier présent dans le montage du dépôt :

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit `
  /opt/soukpulse/spark/batch/historical_to_silver.py `
  --input /opt/soukpulse/data/samples/synthetic_prices.csv
docker compose exec spark-master /opt/spark/bin/spark-submit `
  /opt/soukpulse/spark/transformations/build_gold.py
```

## Observabilité et arrêt

```powershell
docker compose --profile core --profile observability up -d
Start-Process http://localhost:3000
docker compose --profile core --profile processing --profile observability down
```

Supprimer les volumes (`down -v`) efface Kafka, MinIO, Grafana et Prometheus; ne le faire que pour une réinitialisation explicitement souhaitée.
