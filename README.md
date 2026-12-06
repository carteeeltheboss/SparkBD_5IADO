# SoukPulse

SoukPulse permet de suivre l'évolution de l'indice des prix à la consommation (IPC) au Maroc. Le projet utilise **318 304 observations officielles du HCP**, de janvier 2017 à août 2026. Le tableau de bord permet de choisir une ville ou le total national, puis une catégorie.

L'IPC est un indice de base 100 en 2017. Kafka rejoue les données historiques pour la démonstration.

## Lancer le projet sous Windows

Ouvrir **Docker Desktop**, puis PowerShell à la racine du dépôt.

**Première installation.** Copier [`.env.example`](.env.example) vers `.env` si le fichier n'existe pas, puis renseigner les mots de passe locaux. Placer les deux classeurs HCP, `i_i4166_data.xlsx` et `i_i4166_metadata.xlsx`, dans `data/raw/hcp/`. Sur un nouveau poste, récupérer les images Docker du projet et le dossier `tmp/spark-jars/` auprès de l'équipe. La commande de vérification indique les fichiers ou images qui manquent.

Dans `.env`, utiliser le même mot de passe pour `MINIO_ROOT_PASSWORD` et `AWS_SECRET_ACCESS_KEY`.

**Démarrer et vérifier.**

```powershell
.\scripts\setup.ps1
docker compose up -d --no-build --pull never
docker compose ps
```

**Traiter les données.** Quand Airflow affiche `healthy`, lancer la commande suivante. Le traitement prend environ trois minutes sur le poste de démonstration.

```powershell
docker compose exec -T --user spark airflow airflow dags test soukpulse_batch_pipeline
```

## Voir les résultats

- [Tableau de bord IPC](http://localhost:8089/) — choisir une géographie et une catégorie pour voir la courbe et les variations.
- [Airflow](http://localhost:8088/) — ouvrir `soukpulse_batch_pipeline` pour suivre les étapes et lire les résultats des contrôles.
- [Grafana](http://localhost:3000/d/soukpulse-ops) — suivre les messages Kafka pendant le rejeu.
- [MLflow](http://localhost:5000/) — ouvrir l'expérience `soukpulse-hcp-cpi` pour comparer les prévisions. Le dernier mois connu a obtenu une erreur moyenne de **0,560 point d'IPC**, contre **1,359** pour le modèle GBT.

Les mots de passe locaux sont dans `.env`. Pour préparer la soutenance, suivre le [guide de démonstration](docs/demo.md).

**Arrêter le projet.** La commande conserve les données Docker.

```powershell
docker compose stop
```

## Explorer les données sans Docker

Pour consulter les résultats, ouvrir le [notebook d'exploration](data_mining/exploration_ipc_hcp.ipynb). Ses résultats sont déjà enregistrés. Les [7 graphiques PNG](data_mining/figures/) sont prêts pour une présentation.

Pour refaire l'analyse, ouvrir le notebook dans VS Code avec l'extension Jupyter, puis utiliser **Exécuter tout**. Si le noyau Python manque de bibliothèques, installer celles-ci depuis la racine du dépôt et sélectionner ce même environnement Python dans VS Code.

```powershell
python -m pip install -e ".[data]" ipykernel matplotlib
```

Le notebook vérifie la qualité des données, compare les villes et les catégories, et produit des boîtes à moustaches. Sur **2 812** combinaisons géographie–catégorie possibles, **68** sont absentes. Chaque série présente couvre les **116 mois**.

## Tester et trouver les fichiers

Pour lancer les tests Python. La première commande prépare l'environnement si les dépendances manquent.

```powershell
python -m pip install -e ".[dev,data,quality]"
python -m pytest
```

| Dossier | Où chercher |
|---|---|
| `pipeline/` | Lecture des classeurs, traitement, contrôles, indicateurs et prévisions |
| `data_mining/` | Notebook et graphiques |
| `docs/` | [Guide de démonstration](docs/demo.md) et [résultats des vérifications](docs/validation-log.md) |
| `latex/` | [Rapport](latex/rapport.pdf), [diapositives](latex/soutenance.pdf), [proposition](latex/proposition.pdf) et [fiches individuelles](latex/contributions.pdf) |

Validation du sujet par le professeur en attente.
