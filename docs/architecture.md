# Architecture SoukPulse

```mermaid
flowchart LR
  HCP[Excel HCP] --> CSV[CSV normalisé]
  CSV --> B[Batch Spark]
  CSV --> K[Kafka Connect FilePulse / Kafka]
  K --> S[Spark Structured Streaming]
  B --> BB[Delta Bronze batch]
  S --> BS[Delta Bronze stream]
  BB --> GX[Great Expectations]
  BS --> GX
  GX --> SI[Silver une ligne par chemin et identifiant]
  SI --> G[Gold tendances et cube Spark SQL]
  G --> ML[MLlib et MLflow]
  ML --> P[Gold prédictions]
  G --> UI[Tableau de bord métier]
  K --> GF[Prometheus / Grafana]
```

Airflow exécute la chaîne de gauche à droite, avec un seul DAG actif à la fois. Tous les fichiers de traitement HCP se trouvent dans `pipeline/`. Spark s'exécute avec un master et un worker. MinIO héberge les tables Delta et les checkpoints. Les deux petites tâches d'initialisation créent les topics et le bucket si nécessaire.

- **Bronze** garde les réceptions et leur provenance. Une transaction Delta enregistre chaque version du CSV batch une fois. Pour le streaming, Spark reprend les offsets du checkpoint et Delta protège l'écriture d'un microbatch rejoué.
- **Silver** valide les valeurs des deux chemins avec Great Expectations. Des copies identiques sont attendues. Deux valeurs différentes pour le même identifiant bloquent la publication et apparaissent dans le rapport de qualité. Silver garde un exemplaire par chemin et identifiant.
- **Gold** réconcilie les deux chemins avec Spark SQL. Il publie une ligne par observation, avec les indicateurs `seen_batch` et `seen_stream`, les variations de mois et d'année, et un cube SQL par période, géographie et niveau. Le tableau métier affiche les séries Gold globales et par division. Les prédictions de test sont stockées dans une table Gold séparée.

`observation_date` est le mois économique. `ingested_at` date la réception du fichier ou du message Kafka. Le flux HCP rejoue un fichier historique. Les données mensuelles sont modestes pour Spark. Cette architecture sert à démontrer les deux traitements et leur réconciliation.

Le catalogue versionné est consultable dans [datasets.yml](../catalog/datasets.yml). Il est proposé comme catalogue local. L'acceptation du format et du rejeu relève du professeur.
