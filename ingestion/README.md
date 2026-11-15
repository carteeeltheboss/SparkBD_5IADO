# Ingestion contracts

`prices-filepulse.json` configures Kafka Connect FilePulse to move completed CSV files from `data/replay/incoming` to `data/replay/finished` and publish parsed rows to `morocco.prices.raw`.

The committed fixture is copied—not moved directly—into the incoming directory:

```powershell
New-Item -ItemType Directory -Force data/replay/incoming | Out-Null
Copy-Item data/samples/synthetic_prices.csv data/replay/incoming/prices-$(Get-Date -Format yyyyMMddHHmmss).csv
```

The file is historical replay. Kafka arrival time is not observation time. FilePulse offsets prevent re-reading the same named file, while downstream `observation_id` provides business idempotence. Use a new filename only for an intentional replay; Gold still deduplicates identical source keys.
