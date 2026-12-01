# Contrôle avec la fixture synthétique

Le [README](../README.md) décrit le pipeline principal HCP. La fixture de prix fictifs conserve le contrôle technique Kafka → Spark → Delta d'origine.

```powershell
$env:PYTHONPATH = (Resolve-Path src).Path
python scripts/run_local_vertical_slice.py
Invoke-RestMethod -Method Put -ContentType 'application/json' -Uri http://localhost:8083/connectors/soukpulse-price-replay/config -Body ((Get-Content ingestion/connectors/prices-filepulse.json -Raw | ConvertFrom-Json).config | ConvertTo-Json)
Copy-Item data/samples/synthetic_prices.csv "data/replay/incoming/prices-$(Get-Date -Format yyyyMMddHHmmss).csv"
```

Lorsque FilePulse a déplacé le CSV dans `data/replay/finished`, lancer les jobs et le contrôle.

```powershell
docker compose exec -T -e SOUKPULSE_STREAM_ONCE=true spark-master /opt/spark/bin/spark-submit /opt/soukpulse/spark/streaming/kafka_to_bronze.py
docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/soukpulse/spark/batch/historical_to_silver.py --input /opt/soukpulse/data/samples/synthetic_prices.csv
docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/soukpulse/spark/transformations/build_gold.py
docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/soukpulse/scripts/spark_smoke_assertions.py
```
