# Faisabilité des données HCP I4166

Dernière validation : 15 novembre 2026. Verdict global : **CONDITIONAL GO**.

## Résumé factuel

| Élément | Résultat inspecté |
|---|---|
| Fichier de données | `data/raw/hcp/i_i4166_data.xlsx`, feuille `Data`, 2 746 lignes physiques × 118 colonnes |
| Structure | titre ligne 1, en-têtes ligne 2, 2 744 séries, 116 colonnes mensuelles |
| Métadonnées | `i_i4166_metadata.xlsx`, feuille `Metadata`, 5 définitions |
| Normalisation | **318 304 observations** = 2 744 séries × 116 mois |
| Couverture | janvier 2017 – août 2026, 116 mois |
| Géographies | 19, dont `National` et 18 villes |
| Catégories | 148 codes : 1 agrégat global, divisions, groupes et classes |
| Mesure | IPC mensuel, **base 100 en 2017**, unité `Indice` |
| Source | Division des Indices Statistiques, Haut-Commissariat au Plan |

Villes : Agadir, Al Hoceima, Béni Mellal, Casablanca, Dakhla, Errachidia, Fès, Guelmim, Kénitra, Laâyoune, Marrakech, Meknès, National, Oujda, Rabat, Safi, Settat, Tanger et Tétouan.

Répartition normalisée : 196 736 observations de classes, 92 916 de groupes, 26 448 de divisions et 2 204 de l'indice global.

## Qualité mesurée

- 0 valeur manquante dans les 318 304 cellules normalisées.
- 0 valeur IPC non numérique; minimum 52,8, maximum 389,8; 0 valeur non positive.
- 0 doublon de clé métier `(géographie, code catégorie, mois)`.
- 0 collision d'`observation_id` déterministe.
- Chaque série contient exactement 116 mois.
- Great Expectations a exécuté les règles de présence, type/date, numérique, unicité, cohérence géographie/catégorie et plage documentée; résultat : succès, 318 304 acceptées, 0 quarantaine.

La plage technique autorisée par la règle (`0 < cpi_index <= 1000`) détecte les valeurs impossibles sans prétendre imposer une borne économique officielle absente des métadonnées. Les originaux sont inchangés et leurs SHA-256 sont consignés dans le profil généré.

## Interprétation et limites

Les métadonnées définissent l'IPC comme la variation relative du prix d'un panier fixe consommé par les ménages marocains. Il s'agit d'un indice, pas d'un prix individuel en MAD. Les fichiers ne contiennent ni poids de catégories, ni micro-prix, ni unité de produit, ni données personnelles. Les contributions pondérées à l'inflation ne sont donc pas calculables à partir de ces seuls fichiers.

La provenance officielle est confirmée dans les métadonnées, mais les conditions de licence et redistribution ne figurent pas dans les classeurs. Elles doivent être archivées depuis data.gov.ma avant toute redistribution publique. Les changements méthodologiques, révisions et calendrier précis de publication ne sont pas documentés dans ces deux fichiers.

## Décision par usage

| Usage | Décision | Justification |
|---|---|---|
| BI des tendances IPC | **GO** | historique mensuel complet, dimensions ville/catégorie et qualité élevée |
| Démonstration Lambda/Big Data | **CONDITIONAL GO** | 318 304 lignes réelles suffisent à démontrer le distribué, mais le volume reste modeste pour justifier Spark économiquement |
| Prévision exploratoire de l'IPC | **CONDITIONAL GO** | 116 mois par série permettent un backtest temporel, mais les séries sont interdépendantes et l'historique reste court pour les ruptures structurelles |
| Prévision de prix produit en MAD | **NO-GO avec HCP seul** | l'IPC n'est pas un prix; Geo Data Maroc reste nécessaire |

Le premier GBT MLlib testé sur l'indice global et les divisions, toutes géographies, est inférieur à la baseline « dernier mois » : test MAE 1,778 contre 0,560 et RMSE 3,592 contre 1,391. Cela démontre que l'infrastructure ML fonctionne, pas qu'un modèle fiable est acquis. La baseline est le meilleur modèle actuel.

## Conclusion

Le jeu HCP est la **source réelle primaire validée actuelle** pour l'analyse et la prévision exploratoire d'indices. Le verdict reste CONDITIONAL GO jusqu'à clarification de la licence, validation professorale et amélioration crédible hors échantillon. Aucune duplication ou interpolation artificielle n'est utilisée pour grossir le jeu.

Geo Data Maroc demeure une future source complémentaire; son volume annoncé d'environ 420 000 observations reste non vérifié jusqu'à réception de l'export original.
