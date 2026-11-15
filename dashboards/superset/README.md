# Dashboard Superset HCP — contrat reproductible

Statut : **préparé, non encore déployé**. La prochaine étape est de publier les tables Delta Gold dans un moteur SQL accessible à Superset et d'exporter le bundle ZIP natif.

Datasets attendus :

- `hcp_cpi_trends`: mois, géographie, niveau/catégorie, IPC, variation MoM et YoY;
- `hcp_cpi_cube`: niveaux d'agrégation, moyenne descriptive, min, max et compte;
- `hcp_cpi_predictions`: date cible, réel, prédiction GBT et baseline lag-1.

Dashboard « Inflation Maroc — HCP » :

1. courbe IPC national global;
2. comparaison multi-villes pour une division choisie;
3. heatmap MoM ville × mois;
4. barres YoY par division;
5. série réel vs prédiction vs baseline avec avertissement si le modèle ne bat pas la baseline;
6. filtres mois, géographie, niveau et catégorie.

Règles : afficher « Indice base 100 en 2017 », ne jamais étiqueter l'IPC comme prix MAD, ne pas montrer de contribution sans poids, et indiquer la dernière période économique séparément de la fraîcheur technique.
