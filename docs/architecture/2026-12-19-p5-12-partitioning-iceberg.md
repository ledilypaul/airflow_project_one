# P5-12 : partitionnement métier et passage à Iceberg (étude)

Date : 2026-12-19. Backlog : `docs/audit/2026-11-23-backlog-phase5.md`, fiche P5-12. Étude seule :
aucun code du projet ne change.

## Ce qui a été essayé

Prototypes hors du projet (`uv run --no-project --with ...`, catalogue SQLite, dossier temporaire) :

| Moteur | Résultat |
|---|---|
| **Polars + pyiceberg 0.12.0** (Polars 2.1.0) | Vérifié. Création, `append`, puis `overwrite(overwrite_filter=EqualTo("lake_source_file", ...))` : rejouer l'écriture d'un fichier remplace ses lignes (2 lignes après rejeu, pas 5). Changement de partitionnement (`update_spec().add_field`) sans réécrire les données (2 specs, lecture intacte). `pl.scan_iceberg(table)` relit la table ; un avertissement demande `polars_iceberg` pour planifier plus vite. |
| **DuckDB** `iceberg` (1.5.6, la ligne `duckdb<2` du projet, et 2.0.1) | Vérifié. `iceberg_scan('<metadata.json>')` relit la table écrite par pyiceberg. Mais `INSTALL iceberg` télécharge l'extension au premier usage. |
| **Spark** (PySpark 4.3.0 du projet) | **Non vérifié.** Le runtime `iceberg-spark-runtime` existe pour Spark 4.0 et 4.1 (1.12.0 sur Maven Central), pas pour 4.2 ni 4.3. Le test du runtime 4.1 sur Spark 4.3 n'a pas pu être lancé (téléchargement du jar refusé par la vérification automatique de la session). |

## Question 1 : `storage.partition_by`

Faisable sans Iceberg. Colonnes métier sous `(lake_run_id, lake_source_file)`. Le point dur de la
fiche est exact : l'overwrite dynamique ne remplace que les partitions présentes dans les nouvelles
données, donc une relance qui produit moins de partitions métier laisse d'anciennes partitions.
Remède : supprimer la partition `(run, fichier)` entière avant d'écrire (les deux writers ont déjà
`delete_partition`), puis écrire. Coût : une fenêtre sans données entre les deux, déjà acceptée
aujourd'hui pour un rejeu qui produit 0 ligne. Effets : le glob dbt
`lake_run_id=*/lake_source_file=*/*.parquet` doit devenir `.../**/*.parquet`, et `lake_layout.partition_path`
et les deux writers doivent connaître les colonnes. Les colonnes doivent être déclarées
(`columns_type`), jamais nulles (une valeur nulle fait un répertoire `__HIVE_DEFAULT_PARTITION__`).

## Question 2 : Iceberg

Ce que ça apporterait : partitionnement caché et modifiable (vérifié), `MERGE` à la place d'un
instantané par listing (vu avec pyiceberg seulement par `overwrite` filtré ; `MERGE` Spark non
essayé), historique des versions (chaque écriture est un snapshot : 3 pour un `append` et un
`overwrite`).

Ce que ça coûte :

- **Spark** : jar à embarquer dans l'image, et pas de runtime pour Spark 4.2 ou 4.3. Rester sur
  PySpark 4.3 oblige à tester un runtime pour une autre version, ou à redescendre.
- **DuckDB / dbt** : le glob de lecture (`transform/macros/lake.sql`) et la règle « aucune extension
  chargée automatiquement » (`profiles.yml`) changent : il faut déclarer `iceberg` et la fournir sans
  accès réseau à l'exécution (image Kubernetes). Les contrats dbt restent valables (même colonnes).
- **Catalogue** : un catalogue SQL sur le Postgres existant (`pyiceberg[sql-postgres]`) suffit en dev ;
  Kubernetes demande un stockage objet partagé (le lac est aujourd'hui local, `RWO`).
- **Idempotence** : `overwrite_filter` sur `lake_source_file` reproduit « remplacer la partition du
  fichier », mais le modèle actuel garde un instantané par listing (`lake_run_id`,
  `latest_snapshot`) : passer à un état courant par `MERGE` change ce modèle, donc dbt et
  `export_postgres` (qui lit le dernier `file_list` `processed`).
- **Lignage** : les noms de jeux de données OpenLineage (chemins `file` du lac) deviendraient des
  identifiants de table ; `utils/lake_lineage.py` et le test de parité avec le listener sont à revoir.
- **Qualité, quarantaine, dérive** : écrivent dans `quality/`, `quarantine/`, `drift_reports/` par
  partition ; ces zones restent en Parquet simple, ou migrent aussi.

## Recommandation

1. **Ne pas migrer vers Iceberg maintenant.** Le gain principal (état courant par `MERGE`) demande de
   reprendre le modèle d'instantanés, et Spark n'a pas de runtime pour sa version actuelle.
2. **Faire `storage.partition_by`** si un besoin métier de lecture par colonne existe (aucun n'est
   exprimé aujourd'hui) : petit, sans dépendance, idempotent avec suppression préalable.
3. **Si Iceberg est retenu plus tard** : pilote sur une table écrite par Polars seul, catalogue SQL
   sur Postgres, lecture DuckDB ; Spark seulement quand un runtime pour sa version existe.

## Entrées de backlog proposées (à valider)

- **P5-12a** `storage.partition_by` : colonnes métier, suppression de la partition `(run, fichier)`
  avant écriture, glob dbt, tests de parité Spark et Polars. Effort M.
- **P5-12b** Pilote Iceberg Polars + DuckDB, catalogue SQL : écriture, relecture dbt, lignage.
  Effort M. Indépendant de P5-12a. Côté Spark, bloqué tant qu'aucun runtime pour Spark 4.3 n'existe.

## Non vérifié

Spark avec Iceberg (écriture, `MERGE`, compatibilité d'un runtime 4.1 sur Spark 4.3), un catalogue
REST, le stockage objet, le coût de migration des données existantes, l'extension DuckDB sans accès
réseau.
