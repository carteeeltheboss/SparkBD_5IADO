# SoukPulse

**Morocco Price Intelligence — Plateforme Big Data de suivi et de prévision des prix à la consommation au Maroc**

> Statut académique : **PENDING PROFESSOR VALIDATION**
>
> Faisabilité HCP : **CONDITIONAL GO**
>
> Échéance : **13 décembre 2026**

SoukPulse est une plateforme Lambda locale qui combine le traitement batch d'un historique et son rejeu événementiel via Kafka Connect, Kafka et Spark Structured Streaming. Les deux voies alimentent un lakehouse Delta Bronze/Silver/Gold sur MinIO et sont réconciliées par identifiant déterministe.

Le jeu réel actuellement validé est l'IPC mensuel officiel du HCP : **318 304 observations normalisées**, 19 géographies, 148 catégories, de janvier 2017 à août 2026. Il mesure un **indice base 100 en 2017**, pas des prix individuels en MAD. L'export Geo Data Maroc reste attendu pour la question initiale produit–ville–prix.

## État réellement exécuté

- Fichiers Excel HCP et métadonnées inspectés, profilés et normalisés sans modifier les originaux.
- Great Expectations 1.3.8 exécuté : 318 304 acceptées, 0 mise en quarantaine.
- Batch Spark et rejeu historique Kafka Connect → Kafka → Spark Structured Streaming exécutés.
- Réconciliation Delta vérifiée : 318 304 observations Silver uniques, sans double comptage.
- Tables Gold de tendances, variations MoM/YoY et cube Spark SQL créées (11 700 cellules de cube).
- DAG Airflow 2.10.5 exécuté avec succès de la disponibilité des fichiers jusqu'au reporting.
- Modèle Spark MLlib GBT enregistré dans MLflow. Sur le test temporel, il est inférieur à la baseline naïve : MAE 1,778 contre 0,560; il n'est donc pas retenu comme meilleur prévisionniste.
- 11 tests Python passent. Superset et une observabilité opérationnelle complète restent à terminer.

## Démarrage local — PowerShell / Docker Desktop

Prérequis : Docker Desktop avec WSL2, Python 3.11 et au moins 8–12 Gio de RAM disponibles. Les fichiers attendus sont déjà nommés `data/raw/hcp/i_i4166_data.xlsx` et `data/raw/hcp/i_i4166_metadata.xlsx`.

```powershell
Copy-Item .env.example .env
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e ".[dev,data,quality]"
python scripts/ingest_hcp_excel.py
python scripts/validate_hcp_quality.py
docker compose --profile core --profile processing --profile ml --profile orchestration --profile observability up -d --build
```

Enregistrer ensuite le connecteur de rejeu HCP :

```powershell
Invoke-RestMethod -Method Post -ContentType 'application/json' `
  -InFile ingestion/connectors/hcp-filepulse.json `
  -Uri http://localhost:8083/connectors
```

Le connecteur déplace le CSV de `data/replay/hcp/incoming/` vers `finished/`. Attendre la fin de l'ingestion avant de lancer le consommateur :

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/soukpulse/spark/batch/hcp_to_silver.py
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/soukpulse/spark/streaming/hcp_kafka_to_silver.py
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/soukpulse/spark/transformations/build_hcp_gold.py
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/soukpulse/scripts/hcp_smoke_assertions.py
docker compose exec airflow airflow dags test soukpulse_batch_pipeline 2026-11-16
```

Interfaces : Spark `http://localhost:8080`, MinIO `http://localhost:9001`, Kafka Connect `http://localhost:8083`, Airflow `http://localhost:8088`, MLflow `http://localhost:5000`, Grafana `http://localhost:3000`.

## Sémantique importante

- `observation_date` est le mois économique publié par le HCP; `ingested_at` est l'heure technique de réception.
- Le flux est un **rejeu contrôlé de données historiques**, jamais une mesure d'inflation en temps réel.
- Bronze est append-only et peut contenir plusieurs ingestions auditables. Silver fait le `MERGE` par `observation_id`; Gold ne compte chaque observation logique qu'une fois.
- Les contributions de catégories ne sont pas calculées : aucun poids n'est fourni dans ces fichiers.
- Les fichiers volumineux, secrets, volumes Docker et rapports générés sont exclus de Git.

Voir [la faisabilité](docs/data-feasibility.md), [l'architecture](docs/architecture.md), [la traçabilité](docs/requirements-traceability.md), [le journal de validation](docs/validation-log.md) et [le runbook](docs/local-runbook.md).

## Prochain fichier de données attendu

Pour revenir à la question de prix individuels, fournir l'export original non modifié dans `data/raw/geodatamaroc/`, avec licence, dictionnaire et provenance. Ne pas renommer ni pré-nettoyer ses colonnes.
