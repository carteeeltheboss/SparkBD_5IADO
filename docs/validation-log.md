# Journal de validation

## Validation finale du 1er décembre 2026

| Contrôle | Résultat observé |
|---|---|
| Docker Compose et Airflow | Images et JAR locaux. Deux DAG ordinaires terminés en 148 s chacun. Un troisième a traité le rejeu de démonstration en 166 s. |
| Idempotence | Les deux premiers passages ont gardé 954 912 réceptions batch et 636 608 stream. Les 636 608 couples chemin-identifiant Silver et les 318 304 identifiants Gold sont restés uniques. |
| Rejeu visible | FilePulse a acquitté 1 000 messages HCP supplémentaires, classés `HISTORICAL_REPLAY_NOT_LIVE`. Bronze stream est passé à 637 608 offsets uniques. Silver et Gold sont restés identiques. Grafana a chargé trois panneaux avec un pic de 12,70 messages/s pour ce rejeu. |
| Qualité et échec contrôlé | 318 304 valeurs HCP acceptées, zéro rejet. Dans un espace Delta isolé, un CPI illisible a fait échouer la tâche Airflow avec le code 1. Le rapport et le CSV de quarantaine ont retenu les deux versions du même fait. |
| Spark SQL | 11 700 cellules. Le total général retrouve 318 304 faits et la cellule nationale générale d'août 2026 donne 119,6. |
| MLlib et MLflow | 2 964 prédictions de test. Run `f5963a1b89184341a6f56a7a805ad103` confirmé `FINISHED` par l'API. MAE/RMSE du GBT de 1,359/2,492 point d'IPC, contre 0,560/1,391 pour le dernier mois. |
| Tableau métier | Chrome en mode sans interface a rendu la courbe et les six lignes du tableau. National 119,6, Rabat 117,9 puis Rabat produits alimentaires 123,2 après changement de filtres. 247 séries Gold, aucune exception JavaScript. |
| Catalogue et sécurité locale | Six tables avec schémas et lignage. Ports publiés en boucle locale et HTTP 403 pour la liste anonyme MinIO. Les mots de passe viennent de `.env`, ignoré par Git. La configuration effective des conteneurs est restée identique. |
| Contrôles du dépôt | Ruff, compilation Python, Compose et 14 tests pytest réussis. Avertissement de style openpyxl sur le classeur d'origine. |

Les journaux de session `tmp/final-run-*.log`, `tmp/final-check-*.log` et `tmp/final-airflow-failure.log` restent sur le poste. Les originaux et les résultats précédents ont été conservés.

## Refactor du 1er décembre 2026

Le dépôt était propre sur `main` avant la création de `refactor/simple-soukpulse`. Le point de départ comptait 29 fichiers Python, environ 1 904 lignes Python et 11 tests réussis. Docker Desktop a retrouvé les images et volumes SoukPulse. Certains conteneurs pointaient encore vers l'ancien chemin du dépôt. Les JAR Spark ont été récupérés de l'ancien conteneur et Compose a recréé les montages à partir des images locales.

- **Airflow** a terminé les six tâches avec succès en 159 secondes sur ce poste. Les journaux de la session sont dans `tmp/refactor-dag-final.log`.
- **Kafka Connect** a acquitté 318 304 nouvelles observations. Le total du topic est passé de 318 304 à 636 608. Le même fichier et le même checkpoint ont été réutilisés lors des relances.
- **Great Expectations** a accepté 318 304 valeurs distinctes et mis zéro ligne en quarantaine. Le test unitaire met en échec et en quarantaine deux valeurs différentes pour le même identifiant.
- **Le contrôle Spark HCP** a mesuré 954 912 lignes en Bronze batch et 636 608 en Bronze stream, toutes les réceptions historiques comprises. Les compteurs Bronze sont restés identiques entre les deux derniers passages. Chaque offset stream était unique. Silver contenait 636 608 couples chemin/identifiant uniques. Gold contenait 318 304 identifiants uniques présents dans les deux chemins, 11 700 cellules de cube et 2 964 prédictions de test.
- **MLflow** indique `FINISHED` pour l'exécution `2f023863e6cb49be9567d75d79c7a789`. La MAE du GBT est de **1,359** point d'IPC et celle du dernier mois de **0,560**.
- **Le tableau métier** a servi 247 séries Gold sur HTTP, avec 116 mois pour la série nationale générale. Le JavaScript a passé le contrôle de syntaxe. Le filtre et le tracé n'ont pas pu être testés dans un navigateur.
- **Grafana** a chargé trois panneaux, avec rafraîchissement à 15 secondes. Les requêtes Prometheus ont retourné 636 608 pour la somme des offsets HCP et un débit positif pendant le rejeu. L'accès anonyme au bucket MinIO a retourné HTTP 403.
- **Le contrôle synthétique distinct** a rejoué la fixture de 74 lignes par Kafka Connect, puis vérifié 74 réceptions par chemin, 4 rejets et 72 lignes uniques en Silver et Gold.
- **Contrôles finaux** avec 12 tests Python réussis, Ruff et `docker compose config --quiet` réussis. Après le refactor, le dépôt compte 27 fichiers Python et environ 1 772 lignes Python. Le tableau métier ajoute une page autonome.

## Validation du 15 novembre 2026

### Sources et profil HCP

- PDF académique rendu et lu : 2 pages; exigences obligatoires reprises dans `requirements-traceability.md`.
- Données : feuille `Data`, 2 744 séries et 116 mois; 318 304 observations normalisées, 2017-01 à 2026-08.
- Métadonnées : IPC mensuel, base 100 en 2017, unité Indice, source HCP.
- Qualité descriptive : 0 null, 0 non-numérique, 0 clé métier dupliquée, 0 série incomplète.
- Great Expectations 1.3.8 : succès; 318 304 acceptées, 0 quarantainée; rapport `reports/quality/hcp_i4166_validation.json`.

### Pipeline distribué HCP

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

### Airflow et MLflow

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

### Contrôles finaux

- `python -m pytest` : **11 passed**, 1 avertissement de style openpyxl non bloquant.
- `python -m ruff check .` : succès après correction de l'alias `datetime.UTC`.
- `python -m compileall -q src scripts tests airflow spark ml` : succès.
- `docker compose ... config --quiet` : succès pour tous les profils.
- Assertions Delta finales : Bronze batch 636 608, Bronze stream 318 304, Silver/Gold 318 304, cube 11 700, 0 doublon Silver.
- Profil `observability` démarré : Prometheus et Kafka exporter sont `up`, métrique `kafka_brokers=1`; Grafana 11.5.2 répond et le dashboard `soukpulse-ops` est provisionné.

### Validation historique synthétique

Le slice antérieur reste reproductible : 74 Bronze batch + 74 Bronze stream → 72 Silver uniques, 4 rejets et 72 Gold. Il est séparé des conclusions HCP et n'est jamais présenté comme donnée réelle.
