# Journal de validation

Tous les résultats ci-dessous ont été observés le 15 novembre 2026. Le projet reste **PENDING PROFESSOR VALIDATION**.

## Sources et profil HCP

- PDF académique rendu et lu : 2 pages; exigences obligatoires reprises dans `requirements-traceability.md`.
- Données : feuille `Data`, 2 744 séries et 116 mois; 318 304 observations normalisées, 2017-01 à 2026-08.
- Métadonnées : IPC mensuel, base 100 en 2017, unité Indice, source HCP.
- Qualité descriptive : 0 null, 0 non-numérique, 0 clé métier dupliquée, 0 série incomplète.
- Great Expectations 1.3.8 : succès; 318 304 acceptées, 0 quarantainée; rapport `reports/quality/hcp_i4166_validation.json`.

## Pipeline distribué HCP

Une première tentative de rejeu a détecté une contamination par un ancien JSONL (363 555 événements). Elle a été annulée avant Silver; le topic HCP a été recréé et les répertoires de rejeu séparés. Le second passage a produit exactement 318 304 messages.

Assertions après batch, streaming, réconciliation et Gold :

```text
bronze_batch       318304 (premier passage; 636608 après relance Airflow auditée)
bronze_stream      318304
silver             318304
invalid                 0
gold_trends        318304
gold_cube           11700
duplicate_silver_ids    0
```

Une relance Airflow ajoute une seconde réception complète en Bronze batch, conformément à son caractère immuable; Silver reste à 318 304 grâce au `MERGE`.

## Airflow et MLflow

- Airflow 2.10.5 : aucun import error, DAG `soukpulse_batch_pipeline` chargé.
- Premier `dags test` : échec utile, car l'image Spark n'exposait pas la commande `python`; DAG corrigé vers `python3`.
- Second `dags test`, date logique `2026-11-16` : **SUCCESS** pour disponibilité, normalisation, GX, Bronze/Silver, Gold, ML et reporting.
- MLflow : run final `b78c1a1364a145b7a65431fd9b288e24` enregistré.

Backtest temporel, HCP overall + divisions, 19 géographies :

| Mesure | GBT MLlib | Baseline lag-1 |
|---|---:|---:|
| Test MAE | 1,77796 | **0,55985** |
| Test RMSE | 3,59224 | **1,39116** |

Train : 19 760 lignes jusqu'à 2024-08; validation : 2 964 jusqu'à 2025-08; test : 2 964. Le GBT n'améliore pas la baseline (gain MAE −217,58 %), donc aucune supériorité ML n'est revendiquée.

## Contrôles finaux

- `python -m pytest` : **11 passed**, 1 avertissement de style openpyxl non bloquant.
- `python -m ruff check .` : succès après correction de l'alias `datetime.UTC`.
- `python -m compileall -q src scripts tests airflow spark ml` : succès.
- `docker compose ... config --quiet` : succès pour tous les profils.
- Assertions Delta finales : Bronze batch 636 608, Bronze stream 318 304, Silver/Gold 318 304, cube 11 700, 0 doublon Silver.
- Profil `observability` démarré : Prometheus et Kafka exporter sont `up`, métrique `kafka_brokers=1`; Grafana 11.5.2 répond et le dashboard `soukpulse-ops` est provisionné.

## Validation historique synthétique

Le slice antérieur reste reproductible : 74 Bronze batch + 74 Bronze stream → 72 Silver uniques, 4 rejets et 72 Gold. Il est séparé des conclusions HCP et n'est jamais présenté comme donnée réelle.
