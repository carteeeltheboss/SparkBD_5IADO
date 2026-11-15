# Traçabilité des exigences académiques

Référence : cahier des charges dans `docs/reference/`. Statut : **PENDING PROFESSOR VALIDATION**.

| Exigence | Statut | Implémentation / configuration | Preuve et reste à faire |
|---|---|---|---|
| Kafka Connect, Debezium ou NiFi | **Exécuté** | `ingestion/connectors/hcp-filepulse.json`, `kafka-connect.Dockerfile` | FilePulse → topic HCP, 318 304 messages |
| Delta Lake ou Iceberg | **Exécuté** | `spark-defaults.conf`, jobs Spark | tables Delta lues par assertions |
| Bronze/Silver/Gold | **Exécuté** | `spark/batch`, `spark/streaming`, `spark/transformations` | comptages et déduplication vérifiés |
| Great Expectations | **Exécuté** | `scripts/validate_hcp_quality.py` | vraie validation GX réussie; échec bloque batch/Airflow |
| Cube analytique Spark SQL | **Exécuté** | `build_hcp_gold.py` | 11 700 lignes de cube; MoM/YoY |
| Spark MLlib + features/évaluation | **Exécuté, non performant** | `ml/training/train_hcp_cpi.py` | split temporel, lags, rolling, GBT, MAE/RMSE; baseline meilleure |
| Airflow | **Exécuté** | `airflow/dags/soukpulse_daily.py`, profil `orchestration` | `dags test` complet SUCCESS |
| MLflow | **Exécuté** | profil `ml`, tracking REST dans training | run `b78c1a1364a145b7a65431fd9b288e24` |
| Superset ou équivalent | **Manquant** | dossier `dashboards/superset` à compléter | ajouter service, connexion et exports de dashboard |
| Grafana temps réel technique | **Partiel** | Prometheus, kafka-exporter, dashboard provisionné | brokers/offsets/lag; ajouter Spark, GX, Airflow et alertes |
| Catalogue de métadonnées | **Partiel acceptable localement** | `catalog/datasets.yml`, schémas JSON, docs lineage | catalogue Git accessible; décision OpenMetadata à faire avec budget RAM |
| Sécurité et RGPD | **Documenté, durcissement manquant** | `.env.example`, `.gitignore`, `docs/governance.md` | aucune donnée personnelle HCP; TLS/RBAC/rotation requis hors local |
| Lambda ou Kappa justifiée | **Exécuté** | ADR 0001, batch + replay stream | 318 304+318 304 Bronze → 318 304 Silver uniques |
| Données marocaines | **Exécuté** | XLSX officiel HCP | provenance HCP; licence de redistribution à archiver |
| Docker Compose faisable | **Exécuté sur un poste** | profils core/processing/ml/orchestration/observability | config valide; mesurer deux autres ordinateurs |
| Équipe de trois | **Planifié** | proposition et plan | rôles définis; contributions individuelles à tracer |
| Rapport 15–20 pages | **À faire** | `reports/` | contenu final après Superset/observabilité |
| Présentation 10–15 slides | **À faire** | `presentation/` | créer après stabilisation |
| Démonstration live | **Partielle** | runbook + pipeline exécutable | écrire scénario chronométré et capturer preuves UI |
| Fiches individuelles | **À faire** | historique Git/tâches | exporter auteurs, reviewers et tests |

## Écarts scientifiques explicites

Le HCP permet de prévoir un indice mensuel, pas un prix produit en MAD. Les contributions de catégories ne sont pas calculées faute de poids. Le volume réel est modeste pour Spark et le GBT ne bat pas la baseline; ces limites sont des résultats, pas des échecs masqués.
