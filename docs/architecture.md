# Architecture technique

SoukPulse conserve une architecture **Lambda** : le batch fournit l'historique de référence; la voie rapide rejoue ce même historique par événements. Le rejeu est une démonstration technique incrémentale, pas une mesure économique en direct.

```mermaid
flowchart LR
  X[HCP XLSX originaux] --> N[Normalisation Python]
  N --> C[CSV canonique batch]
  N --> R[CSV rejeu historique]
  C --> GX[Great Expectations]
  GX --> B[Spark batch]
  R --> KC[Kafka Connect FilePulse]
  KC --> K[(Kafka morocco.hcp.cpi.raw)]
  K --> SS[Spark Structured Streaming]
  B --> BB[(Delta Bronze batch)]
  SS --> BS[(Delta Bronze stream)]
  BB --> M[MERGE observation_id]
  BS --> M
  M --> SI[(Delta Silver HCP unique)]
  GX --> Q[(Quarantaine)]
  SI --> GT[(Gold tendances MoM/YoY)]
  SI --> GC[(Gold cube Spark SQL)]
  SI --> FE[Features temporelles]
  FE --> ML[Spark MLlib]
  ML --> MF[MLflow]
  AF[Airflow] -. orchestre batch/GX/Gold/ML .-> N
  GT --> BI[Superset à provisionner]
  K --> PR[Prometheus / Kafka exporter]
  PR --> GR[Grafana]
```

## Contrat HCP canonique

Les colonnes réelles sont : `observation_id`, `observation_date`, `city` (incluant la valeur `National`), `category_code`, `category_label`, `category_level`, `cpi_value`, `index_base_year`, `measurement_unit`, `source_system`, `source_record_key`, `source_period`, `source_category`, `provenance` et `replay_classification`. Cette dernière vaut `HISTORICAL_BATCH` ou `HISTORICAL_REPLAY_NOT_LIVE`.

L'identifiant est un SHA-256 stable de la source, géographie normalisée, code catégorie et mois. Une observation économique identique provenant des chemins batch et stream possède donc le même identifiant.

## Médaillon et réconciliation

- **Bronze** : append-only, chemin d'ingestion, date d'observation, horodatage d'ingestion, fichier et ligne source. Une relance complète ajoute une réception auditable.
- **Silver** : types, règles GX, quarantaine et `MERGE` Delta sur `observation_id`. Une observation logique n'apparaît qu'une fois.
- **Gold** : tendances, décalages, MoM/YoY et cube par mois, géographie, niveau et catégorie. Le cube contient des moyennes descriptives non pondérées, explicitement nommées ainsi.

Cette séparation rend les relances idempotentes au niveau métier : Bronze peut croître, Silver et Gold restent stables. Les checkpoints streaming sont isolés du batch.

## Analytics et ML

Le cube utilise `GROUP BY CUBE` sur les dimensions pertinentes, avec `avg_cpi_index`, min, max et nombre d'observations. Aucune contribution à l'inflation n'est calculée sans poids officiels. Le modèle utilise uniquement des valeurs disponibles avant la cible : retards 1/2/3/12, moyennes mobiles décalées, mois cyclique, géographie et catégorie. Les séparations train/validation/test sont chronologiques.

## Déploiement local par profils

- `core` : Kafka, Kafka Connect, MinIO.
- `processing` : Spark master/worker.
- `ml` : MLflow.
- `orchestration` : Airflow en `SequentialExecutor` pour la démonstration locale.
- `observability` : Prometheus, Kafka exporter et Grafana.
- `bi` : reste à ajouter pour Superset afin de ne pas imposer sa consommation RAM au cœur.

Airflow orchestre les tâches batch; le consommateur streaming est un service/job indépendant. Les identifiants et mots de passe de `.env.example` sont uniquement des valeurs locales.

## Catalogue

Le catalogue léger versionné (`catalog/datasets.yml`, schémas JSON, lineage) est accessible sans service additionnel. OpenMetadata a été évalué mais son serveur, sa base et son moteur de recherche sont disproportionnés pour le profil portable minimal. Une démonstration OpenMetadata reste optionnelle si la RAM des trois machines le permet.
