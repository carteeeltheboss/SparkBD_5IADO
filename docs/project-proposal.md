# SoukPulse — Proposition de projet

**Statut : PENDING PROFESSOR VALIDATION**

**Titre :** Plateforme Big Data pour le suivi, l'analyse et la prévision des prix à la consommation au Maroc.

**Échéance :** 13 décembre 2026

## Problème et périmètre validable

SoukPulse aide les analystes à suivre l'évolution des indicateurs de prix marocains, comparer les villes, repérer les variations inhabituelles et évaluer une prévision du mois suivant. La source réelle disponible est actuellement l'IPC mensuel officiel du HCP. La question prédictive scientifiquement valide devient provisoirement : **quel sera l'IPC du mois suivant pour une géographie et une division données ?** L'objectif initial de prix moyen produit–ville en MAD sera réactivé seulement après obtention et validation des micro-prix Geo Data Maroc.

## Sources, volume et accès

| Source | Volume inspecté ou annoncé | Accès et usage |
|---|---:|---|
| HCP IPC I4166 | 318 304 observations normalisées; 2017-01 à 2026-08 | deux XLSX officiels présents; source principale actuelle pour indices |
| Geo Data Maroc | environ 420 000 annoncées, non vérifiées | accès demandé; future source de prix individuels si licence et schéma le permettent |
| Fixture synthétique | 74 lignes | infrastructure uniquement, explicitement `SYNTHETIC DEVELOPMENT DATA` |

Le HCP fournit 19 géographies, 148 catégories et un indice base 100 en 2017. Il ne fournit pas de prix en MAD ni de poids de contribution dans ces classeurs.

## Architecture Lambda

Le batch Spark charge l'historique complet; Kafka Connect et Spark Structured Streaming rejouent le même historique progressivement. Bronze préserve les réceptions immuables, Silver valide et déduplique par identifiant déterministe, Gold produit tendances et cube sans double comptage. Ce rejeu démontre l'incrémental mais ne représente pas une inflation « temps réel » : l'indice est mensuel.

## KPIs et ML

KPIs : niveau IPC, variation mensuelle et annuelle, différences géographiques, couverture, fraîcheur technique, débit Kafka, taux de rejet, MAE/RMSE et comparaison à la baseline du dernier mois. Un découpage chronologique évite la fuite de données. Le premier GBT MLlib est moins bon que la baseline; aucun gain prédictif n'est revendiqué.

## Données personnelles et RGPD

L'inspection des deux classeurs HCP n'a révélé aucune donnée personnelle : uniquement géographie agrégée, catégorie, mois et indice. Les mesures restent minimisation, secrets hors Git, moindre privilège, accès Bronze restreint, rétention documentée et arrêt de promotion si une future source contient des identifiants personnels. La licence HCP doit encore être archivée avant redistribution.

## Équipe et stack

1. **Data Platform Engineer** : Docker, Kafka/Connect, MinIO/Delta, Spark streaming, Grafana.
2. **Data Quality & Analytics Engineer** : profilage, Great Expectations, transformations, SQL, Superset, catalogue.
3. **ML & Delivery Engineer** : features, MLlib, MLflow, Airflow, tests, rapport et présentation.

Stack : Python 3.11, Kafka 7.7.1, FilePulse, Spark 3.5.3, Delta 3.2.1, MinIO, Great Expectations 1.3.8, Airflow 2.10.5, MLflow 2.20.3, Superset à provisionner, Prometheus/Grafana et Docker Compose à profils.

**Décision demandée :** validation du sujet, de l'architecture Lambda et du pivot temporaire vers la prévision exploratoire d'IPC jusqu'à réception des micro-prix.
