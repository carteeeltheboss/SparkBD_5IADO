# Exigences du projet

Référence et date de remise du **13 décembre 2026** dans le [cahier des charges](reference/cdc%20projet%20Processus%20Decisionnel%20BigData.pdf). Validation professorale en attente.

| Exigence | Preuve vérifiée sur le poste |
|---|---|
| Kafka Connect et flux | FilePulse a acquitté un rejeu de 1 000 messages supplémentaires. Kafka a exposé leur classification et Spark a écrit 1 000 offsets distincts en Bronze. |
| Lambda, batch et streaming | Les deux entrées Bronze ont été contrôlées. Gold a réconcilié 318 304 identifiants présents dans les deux chemins. |
| Delta et médaillon | MinIO héberge les tables. Deux relances ordinaires ont donné exactement les mêmes compteurs. |
| Great Expectations | 318 304 faits acceptés. Le test isolé dans Airflow a fait échouer la tâche et écrit deux lignes en quarantaine. |
| Cube Spark SQL | 11 700 cellules, total général de 318 304 faits, IPC national général d'août 2026 de 119,6. |
| Spark MLlib | 2 964 prédictions de test chronologiques. La MAE du GBT est de 1,359 contre 0,560 pour le dernier mois. |
| Airflow et MLflow | Six tâches réussies. L'API MLflow a confirmé le run `f5963a1b89184341a6f56a7a805ad103` et ses paramètres et métriques. |
| Superset ou équivalent | Tableau métier local sur le port 8089. Chrome a rendu les données Gold et actualisé la courbe et les valeurs après les choix géographique et catégorie. |
| Grafana | Trois panneaux chargés et débit positif mesuré pendant le rejeu. |
| Catalogue | Six tables avec provenance, schémas et lignage. Le format local est à faire valider par le professeur. [Catalogue](../catalog/datasets.yml) |
| Sécurité et RGPD | Ports locaux, HTTP 403 pour la liste anonyme du bucket, données et fichier local `.env` ignorés par Git. Les classeurs examinés contiennent des agrégats sans données personnelles identifiées. [Gouvernance](governance.md) |
| Docker Compose local | Démarrage avec les images et JAR en cache, sans reconstruction. Les six volumes nommés ont été conservés. |

La [proposition](project-proposal.md) répartit les rôles du trinôme. Le professeur doit confirmer le périmètre IPC et que le rejeu historique répond à la demande de source en flux. L'accès Geo Data Maroc et les conditions de redistribution HCP restent à confirmer.

Le [rapport](../latex/rapport.pdf) compte 16 pages et les [diapositives](../latex/soutenance.pdf) sont au nombre de 12. La [fiche de proposition](../latex/proposition.pdf) tient sur une page. Les [fiches individuelles](../latex/contributions.pdf) sont prêtes à renseigner. Les commandes sont dans le [guide de démonstration](demo.md) et les résultats détaillés dans le [journal de validation](validation-log.md).
