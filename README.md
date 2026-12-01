# SoukPulse

SoukPulse suit l'indice des prix à la consommation au Maroc. Les classeurs officiels HCP I4166 couvrent **318 304 observations**, 19 géographies et 148 catégories de janvier 2017 à août 2026. L'IPC est un indice mensuel de base 100 en 2017. Le flux rejoue cet historique. L'accès aux prix en dirhams via Geo Data Maroc reste en attente.

## Cinq commandes sous PowerShell

Démarrer Docker Desktop avec WSL2. Les classeurs d'origine se trouvent dans `data/raw/hcp/`. Le précontrôle utilise les images et les JAR Spark déjà en cache dans `tmp/spark-jars/`. Lancer le DAG quand Airflow apparaît **healthy** dans `docker compose ps`.

| Action | Commande |
|---|---|
| Vérifier le poste | `.\scripts\setup.ps1` |
| Démarrer | `docker compose up -d --no-build --pull never` |
| Exécuter le pipeline | `docker compose exec -T --user spark airflow airflow dags test soukpulse_batch_pipeline` |
| Tester Python | `python -m pytest` |
| Arrêter | `docker compose stop` |

Sur un autre poste hors ligne, renseigner les identifiants locaux dans `.env` à partir de [la configuration d'exemple](.env.example), puis transférer les images, les JAR et les classeurs autorisés. `docker compose config --images` liste les images à transférer via `docker save` et `docker load`. Les volumes existants conservent leurs comptes et leurs résultats. Pour les tests Python, installer les dépendances si nécessaire avec `python -m pip install -e ".[dev,data,quality]"`.

## Le pipeline en six fichiers

| Fichier | Rôle |
|---|---|
| `pipeline/ingest.py` | Lit les classeurs, calcule les identifiants stables et écrit le CSV commun. |
| `pipeline/batch.py` | Charge l'historique dans Bronze batch. |
| `pipeline/stream.py` | Rejoue le CSV avec Kafka Connect et enregistre les messages dans Bronze stream. |
| `pipeline/clean.py` | Exécute Great Expectations, isole les rejets et déduplique chaque chemin dans Silver. |
| `pipeline/analytics.py` | Réconcilie les deux chemins en Gold, calcule les indicateurs et produit le cube Spark SQL. |
| `pipeline/train.py` | Évalue Spark MLlib face au dernier mois observé et enregistre les mesures dans MLflow. |

## Interfaces et soutenance

[Airflow](http://localhost:8088/) · [Tableau métier](http://localhost:8089/) · [Grafana](http://localhost:3000/d/soukpulse-ops) · [MLflow](http://localhost:5000/)

Le [guide de démonstration](docs/demo.md) donne les commandes, les points à montrer et une méthode de rejeu visible sur un poste déjà initialisé. Le [contrôle synthétique](docs/local-runbook.md) reste disponible indépendamment du HCP.

La [proposition](latex/proposition.pdf), le [rapport technique](latex/rapport.pdf), les [diapositives Beamer Madrid](latex/soutenance.pdf) et les [fiches individuelles](latex/contributions.pdf) se trouvent dans `latex/` avec leurs sources. Le [catalogue](catalog/datasets.yml), la [matrice du cahier des charges](docs/requirements-traceability.md) et le [journal de validation](docs/validation-log.md) donnent les preuves et les limites.

**PENDING PROFESSOR VALIDATION.** Le dernier mois observé a obtenu une MAE de 0,560 point d'IPC, contre 1,359 pour le GBT. Les moyennes du cube sont descriptives et sans poids officiels.
