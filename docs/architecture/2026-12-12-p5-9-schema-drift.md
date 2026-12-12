# P5-9 — Détection de dérive de schéma

- **Date :** 2026-12-12
- **Branche :** `feat/p5-9-schema-drift` (depuis `develop`)
- **Backlog :** fiche P5-9 ; spécification : `2026-12-12-jalon-fiabilisation-specs.md`, section 3 et décisions D4, D5, D6

## Pourquoi

Un fournisseur ajoute, retire, renomme ou déplace une colonne, ou change le format d'une valeur. Avant
P5-9, le fichier échouait au contrôle d'en-tête avec un message technique (code 1, rejoué pour rien), ou,
sans `columns_type`, ses valeurs devenaient nulles ou décalées en silence. L'utilisateur doit savoir ce qui a
changé et décider, source par source, si le changement bloque.

## Ce qui change

- **`pipeline/schema/`** (ni Airflow, ni PySpark, ni `pipeline/engine/*`) :
  `model.py` (`Schema`, `Column`), `convert.py` (les règles de `from_text`, déplacées de
  `pipeline/engine/polars/types.py`, qui les ré-exporte), `observe.py` (observation), `drift.py`
  (`compare`, `ReadPlan`, `SchemaDriftFailed`, `drift_results`).
- **`Engine.observe_schema(path, config)`**, même implémentation (`observe_file`) pour Spark et Polars :
  la parité est obtenue par construction. `Engine.read(path, config, plan=None)` : sans plan, l'appel est
  celui d'avant.
- **`pipeline/jobs/ingest.py::check_schema_drift`**, avant `engine.read` : observe, charge la référence,
  compare, enregistre, ou lève `SchemaDriftFailed`. `final_exit_code(..., deterministic_drift=0)`.
- **`SchemaDriftSection`** (`pipeline/config/models.py`, `extra="forbid"`, défauts `on_added: warn`, les trois
  autres `fail`). `on_reordered` autre que `fail` exige csv/txt avec en-tête.
- **`file_list.observed_schema` (JSONB)**, `utils/SQL/script_tables.sql` (un `ALTER ... ADD COLUMN IF NOT
  EXISTS`, le script reste rejouable de bout en bout), `load_reference_schema` / `save_observed_schema`
  (`utils/functions_utils.py`). `list_file_from_db` renvoie aussi `source_name`.
- **Code 7** : `EXIT_SCHEMA_DRIFT` dans `utils/exit_codes.py` (sens et `NO_RETRY`). L'opérateur Spark, la tâche
  Polars et `utils/failure_alert.py` le lisent depuis ce module : aucune liste à tenir à jour ailleurs.
- **Résultats** : une ligne par cas dans `quality/<table>` (`check_type: schema_drift`, `check_name:
  schema_drift(<cas>)`, JSON dans `message`, politique dans `check_definition`), modèle `SchemaDriftCheck`
  hors de l'union `QualityCheck` (non déclarable dans le YAML).

### Décisions de conception

- **Observation (D5).** csv/txt : l'en-tête et 1 000 lignes, lues en texte par `pl.scan_csv(n_rows=1000,
  infer_schema=False)`. Par colonne : combien de valeurs non vides, et pour chaque type neutre combien se
  convertissent (`from_text`). Un type est « compatible » si au moins une valeur se convertit ; le type
  inféré est le premier de `boolean, int, long, double, date, timestamp` où toutes se convertissent, sinon
  `string`. Comme `from_text` lit « 2026-11-01 10:00 » comme une `date` (Spark ignore l'heure), `date`
  n'est inféré que si **aucune** valeur n'a d'heure ; sans cela une colonne d'horodatages serait inférée `date`.
- **Type incompatible.** `aucune valeur non vide ne se convertit` (valeurs vides ignorées ; une colonne sans
  valeur ne change jamais de type). Sans échantillon (Parquet, xlsx) : deux types différents.
- **Référence.** `columns_type`, sinon `observed_schema` de la dernière ligne `processed` de la source
  (`id` décroissant, hors la ligne courante). Sans `columns_type`, la référence est le schéma **attendu mis
  à jour** par le fichier (`_reference`, revue C-3 et C-4) : les colonnes attendues, dans leur ordre, avec le
  type joint le plus large de l'attendu et de l'observé. Une colonne ajoutée acceptée n'y entre pas (D6 : le
  fichier suivant la signale et la retire de nouveau). Une colonne **retirée** acceptée y reste, avec son
  type : sans cela, quand elle revient elle serait « ajoutée », donc jamais écrite (effet de cliquet, C-4).
  Une colonne sans aucune valeur dans l'échantillon garde le type attendu (rien à apprendre). Pour réinitialiser
  une référence : voir `docs/exploitation/derive-de-schema.md`.
- **Élargissement (C-3).** Sans `columns_type`, un type observé plus large que la référence n'est pas une
  dérive : `null` vers tout, `int` < `long` < `double` (donc Arrow `int32` < `int64` < `double`), `float` <
  `double`, `date` < `timestamp`, tout < `string` ; la référence devient le type joint. L'inverse (rétrécir)
  reste un `type_change` sans échantillon. Pour le CSV (échantillon), la règle est `type attendu dans les
  types convertibles, ou élargissement` **sans** le cas « vers `string` » : un type inféré `string` veut dire
  qu'aucune valeur ne se convertit, ce que D5 appelle un changement (sinon un nombre devenu texte passerait).
  Parquet et xlsx (sans échantillon) acceptent « vers `string` ». `columns_type` ne s'élargit jamais : le
  contrat est le YAML.
- **Écart à la spec : les configs de repli.** La spec compare une source par défaut au dernier fichier
  `processed` « de la même source ». `ingest__unmatched` lit des fichiers sans rapport sous un seul nom de
  source (`unmatched`) : comparer l'un à l'autre ferait échouer chaque fichier. Pour une config de
  `defaults/`, la référence est donc le dernier état **du même `file_path`**.
- **Décision (revue C-4) : les configs de repli sont exemptées de D6.** Elles n'écrivent que raw et leur
  contrat (`config/defaults/*.yaml`) est que rien n'est perdu en silence : une colonne ajoutée y est lue et
  écrite normalement (pas de plan de lecture, le fichier est lu tel quel), et entre dans la référence ; la
  dérive reste signalée (`warn` dans le log, une ligne `quality/` s'il y a une zone staging, `fail` si la
  config le demande). D6 (colonne ajoutée jamais écrite) vaut pour les sources dédiées. Avec `columns_type`
  dans une config de repli, rien ne change.
- **Lecture par nom (D6).** Dérive acceptée (ajout, retrait, ordre) : un `ReadPlan`. Pour csv/txt avec
  `columns_type`, le reader reçoit un `columns_type` reconstruit dans l'ordre du fichier (types déclarés,
  `string` pour les colonnes ajoutées) : le contrôle d'en-tête (`enforceSchema: false`, Polars) passe, et la
  conversion reste celle du parser de chaque moteur. Puis sélection dans l'ordre déclaré (la colonne ajoutée
  disparaît) et colonnes retirées remplies de null. Sans `columns_type` : sélection par nom seulement.
  Pas de dérive structurelle : aucun plan, lecture identique à avant.
- **Dérive bloquante.** Le fichier est `failed` avant `pending` et avant la lecture. Raw d'une tentative
  précédente est laissé (comme pour un contrôle qualité bloquant, qui garde raw), la partition de staging est
  retirée, la partition `quality/` est réécrite avec la dérive. Un échec d'enregistrement ajoute une note au
  message et rend l'échec non déterministe (code 1, comme pour la qualité).
- **Priorité (D4).** Tous les échecs déterministes : 7 si une dérive, sinon 6. Un échec non déterministe : 1.
- **Un échec d'observation ne bloque pas.** Chemin non local, encodage non UTF-8 sous Spark, échantillon
  illisible : avertissement `schema not observed, drift not checked`, lecture comme avant. Le reader donne
  lui-même l'erreur d'un fichier réellement mauvais.
- **Options Spark traduites** pour l'observation (`SPARK_TO_POLARS_OPTIONS`) : `sep`/`delimiter`, `header`,
  `quote`, `comment`, `nullValue`, `lineSep`. Sans `header`, Spark lit la première ligne comme une donnée
  (`_c0...`) : c'est ce que l'observation fait (`has_header=False`). Les autres options sont ignorées.
- **Options Spark qui changent la conversion d'une valeur (revue C-1).** L'observation applique les règles de
  Polars : elle ne les suit pas, donc **le type des colonnes concernées n'est pas jugé** (`unjudged_types`,
  type attendu dans l'ensemble ; la structure reste contrôlée : ajout, retrait, ordre, nombre de colonnes).
  `dateFormat` : `date` ; `timestampFormat`, `timestampNTZFormat` : `timestamp` ; `nanValue`, `positiveInf`,
  `negativeInf` : `float` et `double` ; `locale` : tout type numérique, `date` et `timestamp`. Noms comparés
  sans tenir compte de la casse, comme Spark. Sans cela, `dateFormat: dd/MM/yyyy` avec `d: date` sortait en
  `type_change` (code 7) alors que Spark lit la colonne.
- **`header` sans `enforceSchema: false` (revue C-2).** Spark applique alors `columns_type` **par position** et
  ignore les noms de l'en-tête (`enforceSchema` vaut true par défaut). L'observation nomme donc les colonnes
  par position avec `columns_type` (les suivantes `_c<i>`), comme sans en-tête ; nombre de colonnes et types
  restent contrôlés. Lire par nom (`on_reordered` autre que `fail`) n'a de sens qu'avec `enforceSchema: false`
  : `SourceConfig` le refuse sous Spark avec `columns_type` (sans `columns_type`, les noms viennent de
  l'en-tête, la règle ne s'applique pas).

## Faits vérifiés (2026-12-12)

- **Schéma positionnel dans l'ordre observé et `enforceSchema: false`** (PySpark 4.3.0, fichier
  `amount,id,extra`) : lu correctement avec le schéma dans l'ordre observé ; le schéma dans l'ordre déclaré
  échoue sur l'en-tête ; la sélection par nom redonne l'ordre déclaré. C'est la base de la lecture par nom.
- **Coût d'une seconde ouverture** (Polars 2.1.0, fichier de 120 Mo, 3 millions de lignes) :
  `scan_csv(n_rows=1000).collect()` en 0,1 s, la fin du fichier n'est pas lue.
- **Chemin distribué** : `pl.scan_csv("hdfs://...")` échoue (`no object_store_builder registered`) ;
  `s3://...` attend plus de 16 s (service de métadonnées AWS) avant d'échouer, sans les identifiants de
  Spark. D'où `NotObservable` avant tout appel à Polars. La liste des fichiers (`pipeline/extractor`) ne
  produit que des chemins locaux : le cas ne se présente que pour une ligne insérée à la main.
- **SQL sur PostgreSQL 17** (conteneur jetable `postgres:17`) : `script_tables.sql` rejoué deux fois sans
  erreur, `CAST(:schema AS JSONB)` et la requête de référence (`ORDER BY id DESC LIMIT 1`, filtre
  `file_path` optionnel par `CAST(:file_path AS TEXT) IS NULL`) donnent le résultat attendu, accents inclus.
- **Parité des moteurs** (`tests/unit/engine/test_p5_7_engine_golden.py`, étendu) : onze sources, une par cas
  et par politique, lues par Spark et par Polars : mêmes statuts, mêmes messages, mêmes partitions (lignes et
  schémas physiques, `quality/` comprise), même code (7).
- **Aucun import** de `pipeline/engine/polars` par le job Spark, ni d'Airflow, ni de PySpark par
  `pipeline.jobs.ingest` et `pipeline.schema.drift` (tests d'import en processus neuf, existants, verts).

## NON vérifié

- Le retour de `psycopg2` pour une colonne JSONB en `dict` (comportement documenté du pilote, non rejoué ici) :
  `load_reference_schema` suppose un `dict`.
- Une vraie base peuplée avec l'ancien schéma : seul le rejeu du script sur une base vide puis sur elle-même
  a été fait. Les lignes d'avant n'ont pas de `observed_schema` : le premier fichier `processed` après le
  déploiement sert de référence.
- Les décisions de la revue (C-1 à C-4) sont testées sur l'observation, `compare` et l'orchestration (moteur
  Polars) ; aucune n'a été rejouée avec une lecture Spark réelle (`dateFormat`, `locale`, `enforceSchema`
  par défaut avec un en-tête différent).
- Le CSV **sans en-tête** avec une colonne ajoutée ou retirée acceptée, de bout en bout, sous Spark (la
  construction du schéma positionnel est testée, pas la lecture complète).
- xlsx : les options Excel de Spark sont celles de pandas ; l'observation ne suit que `sheet_name`. Sous
  Polars, les options sont passées à `pl.read_excel`. Pas de test de dérive xlsx de bout en bout.
- Les options CSV de Spark non traduites (`multiLine`, `skipLines`...), l'encodage non UTF-8 (observation
  sautée), un fichier à BOM ou à lignes irrégulières sous Spark : l'échantillon peut différer de la lecture.
- kind et le chart Kubernetes : non touchés, pas de run. L'image n'a pas été reconstruite.
- Seuil de renommage 0,8 : `country` / `pays` ne sont pas « proches » (l'exemple de la spec ne
  se déclenche pas) ; `country` / `countries` fait 0,75, non plus. `label` / `labels` fait 0,92.

## Hors périmètre

Correction automatique du YAML (P5-10), évolution du staging dbt quand une colonne est ajoutée, dérive
dans une colonne JSON, quarantaine des lignes non convertibles (P5-13), onboarding (P5-5), bascule de la
référence vers un autre fichier que le dernier `processed`.
