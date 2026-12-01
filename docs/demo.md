# Démonstration SoukPulse

## Avant la soutenance

Démarrer Docker Desktop. Dans PowerShell, depuis le dépôt, vérifier les images, les JAR et les deux classeurs. Prévoir environ trois minutes pour le DAG sur le poste testé.

~~~powershell
.\scripts\setup.ps1
docker compose up -d --no-build --pull never
docker compose ps
~~~

Ouvrir Airflow quand le conteneur est sain. Les comptes de démonstration sont configurés dans le fichier local `.env`. Les volumes existants conservent leurs comptes.

## Pendant la démonstration

1. **Airflow** sur [le port 8088](http://localhost:8088/). Ouvrir `soukpulse_batch_pipeline`, activer le DAG s'il est en pause et cliquer sur **Trigger DAG**. La commande ci-dessous exécute les mêmes étapes au premier plan. Utiliser une seule méthode pour un run.

   ~~~powershell
   docker compose exec -T --user spark airflow airflow dags test soukpulse_batch_pipeline
   ~~~

2. **Ingestion et qualité.** Montrer les deux tâches Bronze, le [connecteur](http://localhost:8083/connectors/soukpulse-hcp-replay/status) et les objets [MinIO](http://localhost:9001/) dans `soukpulse/lakehouse/bronze`. Ouvrir le journal de `validate_and_clean` pour les 318 304 valeurs acceptées et zéro rejet. Si des messages sont encore retenus par Kafka, afficher un exemple. Le mois économique se lit dans `observation_date`.

   ~~~powershell
   docker compose exec -T kafka kafka-console-consumer --bootstrap-server kafka:9092 --topic morocco.hcp.cpi.raw --from-beginning --max-messages 1 --timeout-ms 10000
   ~~~

3. **Réconciliation et cube.** Dans les logs de `build_gold`, montrer les 318 304 faits uniques présents dans les deux chemins. Le contrôle suivant vérifie aussi les offsets, le total du cube et l'IPC national du dernier mois.

   ~~~powershell
   docker compose exec -T --user spark -w /opt/soukpulse airflow /opt/spark/bin/spark-submit scripts/hcp_smoke_assertions.py
   ~~~

4. **Tableau métier** sur [le port 8089](http://localhost:8089/). Montrer National, catégorie générale, août 2026, IPC 119,6. Passer à Rabat (117,9), puis sélectionner la division des produits alimentaires (123,2). La courbe et le tableau se mettent à jour.
5. **Grafana** dans [SoukPulse Operations](http://localhost:3000/d/soukpulse-ops). Montrer le nombre de brokers, les offsets et le débit. Après rattrapage, un débit nul est attendu. Étendre la plage à l'heure du dernier rejeu pour voir la montée.
6. **MLflow** sur [le port 5000](http://localhost:5000/). Ouvrir `soukpulse-hcp-cpi` et un run terminé. Comparer les erreurs du GBT au dernier mois. La référence obtient les meilleures MAE et RMSE sur le test.

## Rejeu visible sur un poste déjà initialisé

Le DAG ordinaire réutilise le fichier déjà publié et le checkpoint. Pour montrer une nouvelle arrivée dans Kafka, ouvrir Grafana puis déposer une copie des 1 000 premières observations HCP déjà chargées. Cette action volontaire ajoute des réceptions Bronze et conserve le même nombre de faits Gold. Lancer le DAG après le déplacement du fichier dans `finished/`.

~~~powershell
$csv = 'data/generated/hcp/hcp_i4166_canonical.csv'
$name = "demo-hcp-$(Get-Date -Format yyyyMMddHHmmss).csv"
$staged = Join-Path 'data/replay/hcp' "$name.tmp"
$ready = Join-Path 'data/replay/hcp/ready' $name
$rows = Get-Content -LiteralPath $csv -Encoding UTF8 -TotalCount 1001
[IO.File]::WriteAllLines((Join-Path (Get-Location) $staged), [string[]]$rows)
Move-Item -LiteralPath $staged -Destination $ready
~~~

Arrêter avec `docker compose stop` après la présentation. Les volumes et les résultats restent disponibles.
