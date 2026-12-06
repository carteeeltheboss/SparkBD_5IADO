# SoukPulse

SoukPulse suit l’évolution de l’indice des prix à la consommation (IPC) au Maroc. Le tableau de bord permet de choisir une ville et une catégorie, puis de comparer les variations sur un mois et sur un an.

**318 304 observations officielles** · **19 géographies** · **janvier 2017 à août 2026** · **base 100 en 2017**

[Jeu de données HCP I4166](https://data.gov.ma/data/fr/dataset/data_i4166) · [Présentation](latex/soutenance.pdf) · [Notebook et résultats](data_mining/exploration_ipc_hcp.ipynb)

## Ce qu’on a fait

- Spark charge les fichiers du HCP. Kafka rejoue le même historique pour la démo. Après les contrôles qualité, les deux chemins sont réunis dans une table où chaque observation compte une seule fois.
- Le tableau de bord affiche l’IPC et ses variations. Le notebook explore la couverture des données, les écarts entre villes et la dispersion par catégorie. Les [7 graphiques](data_mining/figures/) sont disponibles en PNG.
- Sur le test de prévision, reprendre l’IPC du mois précédent a donné une erreur absolue moyenne de **0,560 point d’IPC**, contre **1,359** pour le modèle GBT.

## Lancer le projet sous Windows

1. Ouvrir Docker Desktop et PowerShell à la racine du dépôt.
2. Télécharger les deux classeurs depuis la [page du HCP](https://data.gov.ma/data/fr/dataset/data_i4166). Les placer dans `data/raw/hcp/` sous les noms `i_i4166_data.xlsx` et `i_i4166_metadata.xlsx`.
3. Copier [`.env.example`](.env.example) vers `.env` et remplir les mots de passe. Utiliser la même valeur pour `MINIO_ROOT_PASSWORD` et `AWS_SECRET_ACCESS_KEY`. Si Docker a déjà des données SoukPulse, garder ses mots de passe actuels.
4. Sur un nouveau poste, récupérer les images Docker du projet et le dossier `tmp/spark-jars/` auprès de l’équipe. Le script `setup.ps1` indique ce qui manque.

~~~powershell
.\scripts\setup.ps1
docker compose up -d --no-build --pull never
docker compose ps
~~~

Quand Airflow affiche `healthy`, lancer le traitement.

~~~powershell
docker compose exec -T --user spark airflow airflow dags test soukpulse_batch_pipeline
~~~

## Utiliser le projet

| Interface | Quoi faire |
|---|---|
| [Tableau de bord IPC](http://localhost:8089/) | Choisir une géographie et une catégorie. Essayer **National → Général**, puis **Rabat → Produits alimentaires**. |
| [Airflow](http://localhost:8088/) | Ouvrir `soukpulse_batch_pipeline` pour voir les étapes et les contrôles. |
| [Grafana](http://localhost:3000/d/soukpulse-ops) | Suivre les messages Kafka pendant le rejeu. |
| [MLflow](http://localhost:5000/) | Ouvrir `soukpulse-hcp-cpi` pour comparer les prévisions. |

Pour arrêter le projet et conserver les données Docker.

~~~powershell
docker compose stop
~~~

## Explorer sans Docker

Les résultats sont déjà visibles dans le [notebook](data_mining/exploration_ipc_hcp.ipynb). Pour refaire l’analyse, placer les classeurs dans `data/raw/hcp/`, installer les bibliothèques depuis la racine, puis ouvrir le notebook dans VS Code avec l’extension Jupyter et cliquer sur **Exécuter tout**.

~~~powershell
python -m pip install -e ".[data]" ipykernel matplotlib
~~~

[Guide de démonstration](docs/demo.md) · [Résultats des vérifications](docs/validation-log.md) · Sujet approuvé par le professeur.
