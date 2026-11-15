# Gouvernance, sécurité et RGPD

## Classification réelle

Les deux classeurs HCP inspectés ne contiennent que mois, géographie agrégée, catégorie et indice. **Aucune donnée personnelle n'a été observée.** Cela ne préjuge pas du futur export Geo Data Maroc, qui devra repasser le même contrôle avant Silver.

La provenance HCP est inscrite dans le fichier de métadonnées. La licence et les conditions de redistribution ne figurent pas dans les classeurs : les originaux restent hors Git et leur diffusion publique est interdite jusqu'à archivage des conditions de data.gov.ma.

## Contrôles

- Secrets injectés par environnement; `.env`, clés, données brutes et volumes sont exclus de Git.
- Empreintes SHA-256, fichier/ligne source, classification de rejeu et lineage sont conservés.
- Bronze est restreint et auditable; Silver/Gold ne contiennent que les champs analytiques nécessaires.
- Great Expectations bloque la promotion et produit un rapport JSON; les rejets sont quarantainés.
- Les tables Delta et checkpoints rendent les traitements reprenables; la réconciliation est déterministe.
- Les événements rejoués sont marqués `HISTORICAL_REPLAY_NOT_LIVE`.
- Les logs ne doivent pas imprimer des lignes sources complètes dans un environnement partagé.

## Limites de sécurité locale

Kafka, MinIO, Airflow, MLflow et Grafana utilisent des mots de passe de développement ou du trafic sans TLS. Airflow utilise SQLite/SequentialExecutor et MLflow SQLite. Cela convient à une démonstration isolée, pas à un déploiement partagé. Avant partage : comptes de service distincts, moindre privilège, TLS, secrets non par défaut, PostgreSQL, sauvegardes et tests de restauration.

## Rétention proposée

- Originaux HCP : durée du projet et période de contestation académique, sous réserve de licence.
- Bronze : même durée que la preuve reproductible, accès restreint.
- Silver/Gold agrégés non personnels : selon besoin analytique et licence.
- Logs : 30 jours; métriques Prometheus locales : 7 jours.
- Fixture synthétique : régénérable.

Toute donnée personnelle future déclenche un arrêt de promotion, une analyse de finalité/base légale/minimisation/rétention et, si nécessaire, une analyse d'impact RGPD.
