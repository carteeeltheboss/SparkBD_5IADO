# Gouvernance, sécurité et RGPD

## Classification réelle

Les deux classeurs HCP inspectés ne contiennent que mois, géographie agrégée, catégorie et indice. **Aucune donnée personnelle n'a été observée.** Cela ne préjuge pas du futur export Geo Data Maroc, qui devra repasser le même contrôle avant Silver.

La provenance HCP est inscrite dans le fichier de métadonnées. Les classeurs ne précisent pas les conditions de redistribution. Les originaux restent hors Git pendant la vérification de ces conditions.

## Contrôles

- Secrets injectés par environnement; `.env`, clés, données brutes et volumes sont exclus de Git.
- Les empreintes SHA-256, le fichier source ou l'offset Kafka, la classification de rejeu et le lignage sont conservés.
- Les ports publiés écoutent sur `127.0.0.1`. Le bucket MinIO interdit l'accès anonyme.
- Great Expectations bloque la promotion et produit un rapport JSON et un CSV de quarantaine en cas de rejet.
- Les tables Delta et checkpoints rendent les traitements reprenables; la réconciliation est déterministe.
- Les événements rejoués sont marqués `HISTORICAL_REPLAY_NOT_LIVE`.
- Les logs ne doivent pas imprimer des lignes sources complètes dans un environnement partagé.

## Limites de sécurité locale

Le périmètre actuel est une démonstration locale. Certains services utilisent des identifiants de développement, et les connexions locales utilisent le réseau Docker et HTTP. Les accès à la machine hôte donnent un accès aux données de la démonstration.

## Rétention proposée

- Originaux HCP : durée du projet et période de contestation académique, sous réserve de licence.
- Bronze : même durée que la preuve reproductible, accès restreint.
- Silver/Gold agrégés non personnels : selon besoin analytique et licence.
- Logs : 30 jours; métriques Prometheus locales : 7 jours.
- Fixture synthétique : régénérable.

Toute donnée personnelle future déclenche un arrêt de promotion, une analyse de finalité/base légale/minimisation/rétention et, si nécessaire, une analyse d'impact RGPD.
