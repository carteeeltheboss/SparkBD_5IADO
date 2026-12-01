# ADR-0001 — Lambda et réconciliation déterministe

- Statut : accepté provisoirement, sous validation professorale
- Date : 2026-11-15

Mise à jour du 1er décembre 2026. Le pipeline HCP valide et déduplique chaque chemin dans Silver, puis réconcilie les deux chemins dans Gold par `observation_id`. Le contrôle synthétique garde son `MERGE` Delta d'origine.

## Contexte

Le projet doit démontrer une ingestion historique et une ingestion événementielle. Les mêmes observations peuvent donc atteindre Silver par deux chemins.

## Décision

Conserver deux Bronze séparés pour l'audit, normaliser vers un contrat Silver commun, puis effectuer un Delta `MERGE` par identifiant métier SHA-256 avant les agrégations. Les offsets Kafka et checkpoints assurent la reprise technique; l'identifiant assure l'idempotence métier.

## Conséquences

Le double comptage batch/stream est évité et la provenance des deux chemins reste visible. En revanche, la qualité de l'identité dépend d'une clé source stable; le mapping devra être revu après inspection réelle. Un rejeu n'est pas qualifié de donnée de marché en direct.
