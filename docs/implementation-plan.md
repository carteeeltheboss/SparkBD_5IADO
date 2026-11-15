# Plan d'implémentation vivant

Mise à jour : 15 novembre 2026. Statut : **PENDING PROFESSOR VALIDATION**.

## Réalisé et vérifié

- [x] Lire le cahier des charges PDF et créer la matrice de traçabilité.
- [x] Inspecter les deux classeurs HCP, calculer leurs profils et documenter le verdict CONDITIONAL GO.
- [x] Normaliser 318 304 observations HCP sans modifier les sources.
- [x] Générer les entrées batch et rejeu Kafka Connect avec classification historique.
- [x] Exécuter Great Expectations et bloquer Silver en cas d'échec.
- [x] Exécuter les voies Spark batch et Structured Streaming vers Delta.
- [x] Réconcilier batch/stream sans doublon Silver.
- [x] Produire tendances MoM/YoY et cube Spark SQL.
- [x] Exécuter le DAG Airflow complet avec retries et propagation d'erreur.
- [x] Exécuter un backtest temporel Spark MLlib, baseline et suivi MLflow.
- [x] Provisionner Kafka/Connect, MinIO, Spark, MLflow, Airflow, Prometheus et Grafana par profils Compose.
- [x] Conserver la fixture synthétique comme test d'infrastructure séparé.

## Travail restant priorisé

- [ ] **P0** Obtenir la validation professorale explicite et archiver la licence/les conditions de redistribution HCP.
- [ ] **P0** Obtenir l'export Geo Data Maroc et revalider la question produit–ville–prix en MAD.
- [ ] **P1** Provisionner Superset, connecter les Gold HCP et exporter les dashboards reproductibles.
- [ ] **P1** Exposer métriques Spark, GX et Airflow à Prometheus; compléter les panneaux Grafana et une alerte démontrable.
- [ ] **P1** Évaluer des baselines saisonnières et modèles par série; ne promouvoir aucun modèle sans gain temporel robuste.
- [ ] **P2** Tester Compose et mesurer RAM/CPU sur les deux autres portables.
- [ ] **P2** Durcir sécurité : comptes de service, TLS, backend PostgreSQL Airflow/MLflow et rotation de secrets pour environnement partagé.
- [ ] **P2** Décider si le catalogue Git suffit à l'évaluation ou déployer OpenMetadata sous profil optionnel.
- [ ] **Livrables** Rédiger rapport 15–20 pages, présentation 10–15 slides et fiches de contribution individuelles.

## Répartition à trois

| Rôle | Responsabilités | Prochaine preuve |
|---|---|---|
| Data Platform Engineer | Kafka/Connect, MinIO/Delta, Spark streaming, Grafana | métriques de latence/lag et test sur second PC |
| Data Quality & Analytics Engineer | HCP, GX, SQL, Superset, catalogue | dashboards exportés et licence archivée |
| ML & Delivery Engineer | MLlib, MLflow, Airflow, CI, livrables | baseline saisonnière et chapitre d'évaluation |

## Prochaine tâche exacte

Ajouter un profil Docker Compose `bi` pour Apache Superset, publier les tables Gold via une base SQL accessible à Superset, puis exporter un dashboard HCP reproductible (tendance nationale, comparaisons de villes, divisions, MoM/YoY). En parallèle, demander au professeur la validation écrite du pivot HCP.
