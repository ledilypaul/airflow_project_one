# Changelog

Toutes les évolutions notables du projet sont documentées ici.

Format : [Keep a Changelog](https://keepachangelog.com/fr/1.0.0/)  
Versioning : [Semantic Versioning](https://semver.org/lang/fr/) — `MAJOR.MINOR.PATCH`

---

## Comment lire ce fichier

| Section | Signification |
|---|---|
| `Added` | Nouvelle fonctionnalité |
| `Changed` | Modification d'une fonctionnalité existante |
| `Fixed` | Correction de bug |
| `Removed` | Suppression de code |
| `Deprecated` | Fonctionnalité qui sera supprimée dans une prochaine version |

---

## [Unreleased]

> Changements en cours, pas encore versionnés.

### Added

- **Étude partitionnement métier et Iceberg (P5-12)** : note `docs/architecture/2026-12-19-p5-12-partitioning-iceberg.md`, sans changement de code. Prototypes Polars + pyiceberg et lecture DuckDB vérifiés ; Spark non vérifié (pas de runtime Iceberg pour Spark 4.2 ou 4.3). Recommandation : pas de migration maintenant ; `storage.partition_by` (suppression de la partition `(run, fichier)` avant écriture) si le besoin existe.
- **Explication des dérives par un LLM (P5-10)** : section optionnelle `llm` d'une source (`provider: ollama | openai`, `model`, `base_url`, `api_key_env`, `timeout`) et tâche `explain_drift`, après la lecture. Elle envoie au modèle les seuls noms de colonnes, types et types de dérive, et publie une explication avec un correctif YAML proposé dans le log et dans `drift_reports/<table>/` ; rien n'est appliqué, la tâche ne fait jamais échouer le run. Appel HTTP en bibliothèque standard (pas de dépendance : le provider `common.ai` tire `pydantic-ai`) ; `http` refusé hors machine locale, pas d'identifiants dans l'URL, redirections non suivies. Pas d'`include_samples` ni de validation humaine dans Airflow (à la demande). Page : `docs/configuration/sources.md`. Note : `docs/architecture/2026-12-19-p5-10-explication-derive.md`.
- **Export du staging vers Postgres (P5-11)** : section `exports` d'une source (`connection_id`, `table`, `mode: snapshot | upsert`, `keys`) et tâche `export_postgres` du DAG `ingest__<source>`. Exige `staging_path` et `columns_type`, et un lac local. COPY dans une transaction, table créée si absente, table d'une autre forme refusée, relance idempotente. Identifiants par la seule Connection. Page : `docs/configuration/sources.md`. Note : `docs/architecture/2026-12-13-p5-11-export-postgres.md`.
- **Onboarding depuis un fichier exemple (P5-5)** : `make onboard FILE=<chemin> NAME=<nom>` (`scripts/onboard_source.py`, `pipeline/onboarding/`, Polars seulement) écrit `config/sources/<nom>.yaml` depuis un CSV, TXT, XLSX ou Parquet : séparateur, en-tête, encodage (repli ISO-8859-1 avec `engine: spark`), types, motif, contrôles en `warn` commentés. Refuse un nom pris, des motifs qui se recouvrent, des tables imbriquées et l'écrasement sans `FORCE=1`. Sortie déterministe, aucune donnée ne quitte la machine. Note : `docs/architecture/2026-12-13-p5-5-onboarding.md`.
- **Quarantaine des lignes non conformes (P5-13)** : section optionnelle `quarantine` (`max_ratio`, défaut 0,05) et sévérité `quarantine` pour `not_null`, `accepted_values`, `range` et `regex`. Les valeurs non convertibles (csv/txt avec `columns_type`) et les lignes en échec vont dans `quarantine/<table>` (colonnes en texte, `quarantine_reasons`) au lieu d'entrer en staging avec une valeur nulle ou de faire échouer le fichier ; les autres continuent. Au-delà du seuil : `failed`, code 6, ni staging ni quarantaine. Mêmes résultats avec Spark et Polars ; `quarantine/` devient une zone réservée. Sans la section, rien ne change. Page : `docs/configuration/qualite.md`. Note : `docs/architecture/2026-12-13-p5-13-quarantaine.md`.
- **Détection de dérive de schéma (P5-9)** : avant de lire un fichier, le job compare son schéma observé au schéma attendu (`reader.columns_type`, sinon le dernier fichier `processed` de la source, gardé dans la nouvelle colonne `file_list.observed_schema`, JSONB) et applique la politique de la section `schema_drift` du YAML (`on_added: warn`, `on_removed`, `on_reordered`, `on_type_change`: `fail` par défaut ; `ignore | warn | fail`). Quatre cas : colonne ajoutée, retirée, réordonnée, type incompatible (aucune valeur non vide des 1 000 premières lignes ne se convertit) ; un renommage probable (similarité de nom 0,8) enrichit seulement le message. Une dérive acceptée est lue par nom ; une colonne ajoutée n'est écrite ni en raw ni en staging. Une dérive bloquante laisse le fichier `failed` sans rien lire ni écrire, enregistre le détail dans `quality/<table>` (`check_type: schema_drift`) et fait sortir le job en **code 7** (`EXIT_SCHEMA_DRIFT`, déterministe, jamais rejoué ; il passe avant 6, et 1 reste prioritaire). Observation commune aux deux moteurs (`pipeline/schema/`, `Engine.observe_schema`) : mêmes statuts, messages, lake et code de sortie, vérifiés par le test doré. Les règles de conversion de `from_text` passent dans `pipeline/schema/convert.py`. **À rejouer avant le déploiement** : `utils/SQL/script_tables.sql` (ajoute `observed_schema`, rejouable). Pages : `docs/configuration/derive-de-schema.md`, `docs/exploitation/derive-de-schema.md`. Note : `docs/architecture/2026-12-12-p5-9-schema-drift.md`.
- **Notifications des alertes (P3-3a)** : service `alertmanager` (`prom/alertmanager` v0.35.1, épinglé par tag et digest) dans le profil `observability` du compose, sur `127.0.0.1:9093`, durci comme Prometheus (`cap_drop: [ALL]`, `no-new-privileges`, racine en lecture seule) ; Prometheus lui transmet ses alertes (`alerting`). `make observability-up` appelle la nouvelle cible `make alertmanager-config` (`scripts/alertmanager_config.py`), qui écrit la configuration (dictionnaire sérialisé en YAML) et les fichiers secrets (webhook Slack, mot de passe SMTP, droits 600, lus par `api_url_file` et `auth_password_file`) dans `secrets/alertmanager/`, ignoré par git et `.dockerignore`. Canaux Slack et e-mail, depuis `ALERTMANAGER_*` (environnement ou `.env`) ; sans canal, rien n'est envoyé et rien n'échoue. Critique après 30 s, répétée toutes les 12 h ; avertissements regroupés sur 5 min, répétés une fois par jour ; `AirflowSchedulerHeartbeatMissing` masque `AirflowTaskStuckScheduled` et `AirflowDagRunStuckQueued`. Chaque règle porte une annotation `runbook_url` vers sa section de la page d'observabilité. Tests `test_p3_3a_*`, dont `amtool check-config` et un envoi vers un récepteur webhook local par l'image du compose (`REQUIRE_ALERTMANAGER=1` en CI). Envoi réel vers Slack ou un serveur SMTP : non vérifié. Note : `docs/architecture/2026-12-12-p3-3a-alertmanager.md`.
- **Image publiée scannée, SBOM et attestations (P5-14)** : le job `image` de `release.yml` scanne l'image avec Trivy avant le push (même image officielle et même digest que `trivy-images`, rapport seul : un `::warning::` par vulnérabilité HIGH/CRITICAL corrigeable), produit un SBOM CycloneDX (joint à la release), puis atteste la provenance (SLSA Build niveau 2) et le SBOM sur le digest poussé. Les notes de release donnent `gh attestation verify oci://ghcr.io/<owner>/<repo>:X.Y.Z --owner <owner>`. Le job demande en plus `id-token: write` et `attestations: write`.
- **Licence Apache 2.0** (`LICENSE`, `license` dans `pyproject.toml`, labels OCI de l'image).
- **Workflow `release.yml`** : un tag `vX.Y.Z` publie l'image sur `ghcr.io/ledilypaul/airflow_project_one:X.Y.Z`, puis la release GitHub avec le wheel, le sdist et les notes de cette section du CHANGELOG (`scripts/release_notes.py`, qui refuse un tag différent de la version de `pyproject.toml`). Relançable à la main sur un tag existant.
- **Workflow `docs-pages.yml`** : la documentation est publiée sur GitHub Pages à chaque push sur `main`.

### Changed

- **Dérive de schéma, revue (P5-9)** : sous Spark, le type des colonnes touchées par `dateFormat`, `timestampFormat`, `timestampNTZFormat`, `nanValue`, `positiveInf`, `negativeInf` ou `locale` n'est plus jugé (la structure l'est toujours) ; avec `header: true` et `columns_type` sans `enforceSchema: false`, les colonnes se comparent par position (Spark ignore alors l'en-tête), et `on_reordered` autre que `fail` exige `enforceSchema: false` ; sans `columns_type`, un élargissement de type (`null` vers tout, `int` < `long` < `double`, `date` < `timestamp`, tout < `string`) n'est plus une dérive et la référence prend le type le plus large ; une colonne retirée acceptée reste dans la référence, donc une colonne qui revient est écrite ; les configs de repli (`config/defaults/`) écrivent une colonne ajoutée (dérive seulement signalée). Remise à zéro d'une référence : `docs/exploitation/derive-de-schema.md`.
- **Un fichier dont les colonnes ne correspondent plus à `columns_type` sort en code 7** (dérive de schéma, P5-9) au lieu de l'erreur d'en-tête du reader (code 1, rejoué). Un fichier conforme est lu comme avant.
- `SECURITY.md` : versions maintenues et signalement privé des vulnérabilités (remplace le modèle GitHub).
- README : badges, liens vers la documentation publiée, l'image et la licence.

---

## [1.0.0] — 2026-11-29

Jalon produit : deux moteurs, Polars par défaut (`docs/audit/2026-11-23-backlog-phase5.md`, P5-7 et P5-8). Chaque entrée a sa note dans `docs/architecture/`.

### Added

- **Moteur Polars** (P5-7, P5-8) — lecture, nettoyage, contrôles qualité et écriture du lake, mêmes résultats que Spark (test doré) ; tâche `polars_read_files` dans le DAG d'une source `engine: polars` (sous-processus, pool `polars`, mêmes codes de sortie). Section `execution: {memory, cpu}` : ressources du pod sur Kubernetes. Source d'exemple `orders_polars`, dans la même table qu'`orders`.
- Groupe de dépendances `spark` (PySpark, pandas), installé par défaut ; job CI `polars-only` (P5-8).

### Changed

- **Moteur par défaut : `polars`** (P5-8). Une source sans `source.engine` est lue par Polars : déclarer `engine: spark` sur une source aux options Spark, ou garder `PIPELINE_DEFAULT_ENGINE=spark`. Les replis `config/defaults/` sont des configs Polars (`engine: polars`) ; `ingest__unmatched` lance le job Polars.
- Session Spark du job en UTC (`spark.sql.session.timeZone`) : un horodatage sans décalage lu par Spark hors UTC change de valeur.

### Migration depuis 0.5.0

1. Source avec des options Spark et sans `source.engine` : déclarer `engine: spark`, ou fixer `PIPELINE_DEFAULT_ENGINE=spark`.
2. Relancer `make airflow-init` (pool `polars` ; sans lui, la tâche reste `scheduled`).
3. Kubernetes : reconstruire l'image avec un nouveau `IMAGE_TAG` et relancer `make k8s-install` (variables `DB_*` dans les pods worker).

### Limites connues

- Le moteur Polars n'écrit que dans un lake local.
- Il garde le fichier en mémoire à l'écriture : prévoir `execution.memory` pour les gros fichiers.
- Kubernetes : déploiement de développement (kind, un nœud) ; xlsx indisponible avec Spark.

---

## [0.5.0] — 2026-11-28

Phase 5, jalon de démo (`docs/audit/2026-11-23-backlog-phase5.md`) : P5-1 à P5-4 et P5-6. Chaque entrée a sa note dans `docs/architecture/`.

### Added

- **Un DAG par source** (P5-3) — `dags/source_pipelines.py` génère `ingest__<source>` depuis chaque YAML de `config/sources/` (`listing`, `schedule`, `retries`, `tags`), plus `ingest__unmatched` ; une config invalide donne `invalid_source__<fichier>` sans casser les autres. Asset `lake_staging__<source>` par source.
- **Couche staging dbt générée** (P5-4) — `make dbt-codegen` écrit les sources, les modèles `stg_<table>__current` et leurs contrats depuis `reader.columns_type` ; `--check` dans `make check` et la CI. Clé `dbt.generate`.
- **Interface `Engine`** (P5-6) — orchestration commune dans `pipeline/jobs/ingest.py`, sans import de moteur ; `SparkEngine` derrière, lake identique avant et après.
- Type `long` (64 bits) et clé `source.engine` (`spark` | `polars`, P5-2).

### Changed

- **Moteur séparé des exemples** (P5-1) — `imdb.yaml` et `orders.yaml` passent dans `examples/config/sources/`, les échantillons dans `examples/data/` ; `config/sources/` est vide dans le dépôt. `PIPELINE_CONFIG_ROOT` choisit la racine de config. `make demo` lance la démo.
- **Config indépendante du moteur** (P5-2) — `pipeline.config` n'importe plus PySpark ; types neutres (`NEUTRAL_TYPES`) ; options du reader validées par (moteur, format).
- `file_list` porte `source_name`, clé unique `(file_path, dag_run_id, source_name)` : rejouer `utils/SQL/script_tables.sql` avant de déployer (P5-3).
- `stg_orders__current` passe en `select *` : une colonne en plus dans le lake fait échouer le contrat (P5-4).

### Fixed

- `apache-airflow-providers-smtp` 3.2.2 (PYSEC-2026-4396).

### Removed

- `list_files_dag`, `list_files_dag_classic`, `read_file_dag` et `config/extractor_config.yaml`, remplacés par les DAG par source (P5-3).
- `pipeline/IMDBExtractor.py`, `IMDBTransform.py`, `config_file.json`, `dags/test_dag.py`, `sandbox/`, `test_notebook.ipynb`, `start_env.sh`, `setup_airflow.sh`, `ExcelReader.read_polars`, `JSONReader`, `HiveWriter` (aucun usage, P5-1).

---

## [0.4.0] — 2026-11-23

Phases 0 à 4-1 du backlog (`docs/audit/2026-11-05-baseline.md`). Chaque entrée a sa note dans `docs/architecture/`.

### Added

- **Assets Airflow** (P1-4, P3-5) — `list_files_dag` → `read_file_dag` (`file_list`, un run par listing) → `transform_dag` (`lake_staging`, événements regroupés) ; `SparkSubmitOperator` avec pool `spark` (P1-5).
- **Config unique validée** (P2-1) — Pydantic, `extra="forbid"`, liste blanche d'options par format.
- **Lake Parquet** (P2-2) — zones raw et staging, partitions `(lake_run_id, lake_source_file)`, `latest_snapshot`, écriture idempotente.
- **Contrôles qualité natifs** (P2-3, P2-6) — six types, sévérités `error`/`warn`, résultats dans le lake, code de sortie 6 sans retry.
- **Couche dbt** (P2-4) — dbt-duckdb orchestré par Cosmos (mode watcher), contrats sur les tables staging.
- **Lignage OpenLineage** (P2-5) — Airflow, Spark (listener épinglé par SHA-256) et dbt.
- **Kubernetes** (P3-2, P3-6) — kind + Helm, KubernetesExecutor, Spark natif `k8s://`, un driver par instance de tâche, RBAC minimal, admission policy, Pod Security `restricted`.
- **Observabilité** (P3-3, P3-8) — métriques OpenTelemetry, collecteur + Prometheus, cinq règles d'alerte testées par `promtool`, ligne `airflow_failure`.
- **Chaîne d'approvisionnement** (P3-4) — Dependabot, pip-audit, Trivy (fichiers et images du compose), gitleaks, actions épinglées par SHA.
- **Client API REST Airflow** (P4-1) — `scripts/airflow_api.py`, cibles `make api-dags`, `api-runs`, `api-trigger`.
- **Documentation Sphinx** (`docs/`, `make docs`).

### Changed

- Airflow 3.3 → **3.4.0** (P3-5, P3-6), SQLAlchemy `>=2.0.50,!=2.1.0` (P3-10).
- Packaging par **uv** (`pyproject.toml`, `uv.lock`) ; imports `airflow.sdk` (P0-4, P1-1).
- Insertion dans `file_list` par Connection Airflow `file_list_db` et `PostgresHook` (P1-2) ; sélection par `dag_run_id` et statuts `processed`/`failed` (P1-3).
- Postgres et Redis du compose liés à `127.0.0.1`, mot de passe Redis, images épinglées par tag et digest (P3-1 partiel, P3-4).

### Fixed

- Mot de passe admin tourné, fichiers sensibles retirés de l'index (P0-1).
- B1, B2, B3 et tests de DAG pour Airflow 3 (P0-2, P0-3).
- Un répertoire vide donne un skip, plus un échec (P1-6).

### Removed

- Déclenchement manuel de `read_file_dag` après chaque listing (remplacé par l'Asset).

---

## [0.3.0] — 2026-05-04

### Fixed

- **`base_processor.py`** — `remove_duplicates()` ne faisait rien : `self.df.dropDuplicates()` ne réassignait pas le résultat. Corrigé en `self.df = self.df.dropDuplicates()`.
- **`functions_utils.py`** — Les `INSERT` n'étaient jamais persistés : `engine.connect()` remplacé par `engine.begin()` qui commit automatiquement à la sortie du `with`.
- **`functions_utils.py`** — `except psycopg2.DatabaseError` ne catchait jamais les erreurs SQLAlchemy. Remplacé par `except SQLAlchemyError`.
- **`functions_utils.py`** — `SELECT *` remplacé par des colonnes explicites ; accès par index numériques (`file[0]`) remplacé par accès par nom (`file["file_path"]`).
- **`local_list_files_dag.py`** — Annotation de type incorrecte `file_list = list[str]` (valeur par défaut) corrigée en `file_list: list[str]` (type hint).
- **`local_list_files_dag.py`** — Code mort (`return 0` après `raise ValueError`) supprimé.
- **`parquet_reader.py`** — Itération incorrecte sur les options (`for item in dict` donnait les clés, pas les paires). Corrigé en `for key, value in options.items()`.
- **`hive_writer.py`** — `HiveWriter` n'héritait pas de `BaseWriter` alors que l'import était présent. Héritage rétabli, imports inutiles (`db_connection`) supprimés, méthode renommée `write()` pour respecter l'interface abstraite.
- **`excel_reader.py`** — `import polars as pl` au niveau module causait un `ModuleNotFoundError` si Polars n'est pas installé. Import déplacé à l'intérieur de `read_polars()`.
- **`excel_reader.py`** — `super().__init__(spark)` manquant dans le constructeur, rendant `self.config_path` indisponible.
- **`local_list_files_dag_python_operator.py`** — `dag_id="list_files_dag"` en conflit avec `local_list_files_dag.py`. Renommé en `list_files_dag_classic`.

### Changed

- **`functions_utils.py`** — `insert_into_file_list()` accepte maintenant un paramètre optionnel `dag_run_id` pour tracer l'origine de chaque insertion.
- **`functions_utils.py`** — `list_file_from_db()` retourne désormais des `RowMapping` (accès par nom de colonne) au lieu de tuples.
- **`functions_utils.py`** — Requêtes SQL wrappées avec `sqlalchemy.text()` pour compatibilité SQLAlchemy 2.0.
- **`db_connection.py`** — Duplication des 5 variables d'environnement supprimée via helper privé `_get_db_env()`.
- **`postgresql_writer.py`** — Typo corrigé : `PostgresWroter` → `PostgresWriter`.
- **`local_list_files_dag.py`** — La task `insert_files` renseigne désormais le `dag_run_id` via `get_current_context()`.
- **`read_files_job.py`** — Accès aux champs par nom (`file["file_path"]`) au lieu d'index numériques.
- **`pyproject.toml`** — Version PySpark alignée sur `requirements.txt` : `^4.0.0` → `^3.5.4`.
- **`extractor_config.yaml`** — Chemins source inexistants remplacés par `./data/` avec commentaire explicatif.
- `print()` remplacé par `logging.getLogger(__name__)` dans tous les modules métier.

### Added (tests)

- `tests/unit/jobs/test_read_files_job.py` — Tests unitaires pour le job Spark standalone.
- `tests/unit/processor/test_base_processor.py` — Tests pour toutes les méthodes de `BaseProcessor`.
- `tests/unit/utils/test_path_utils.py` — Tests pour `normalize_spark_path()`.
- `tests/unit/storage/test_postgresql_writer.py` — Tests pour `PostgresWriter`.
- `tests/unit/dags/test_dags.py` — Tests de structure des DAGs (chargement, tâches, dépendances).
- `tests/unit/utils/test_db_connection.py` — Réécriture complète (l'original mockait psycopg2 au lieu de SQLAlchemy).
- `tests/unit/utils/test_functions_utils.py` — Réécriture complète (l'original utilisait des curseurs psycopg2 inexistants).

---

## [0.2.0] — 2025-11-08

### Added

- `pipeline/jobs/read_files_job.py` — Script Spark standalone exécutable via `spark-submit`, indépendant d'Airflow.
- `dags/local_list_files_dag_python_operator.py` — Version alternative du DAG en style PythonOperator classique, avec documentation détaillée des bonnes pratiques Airflow.

### Changed

- **`local_read_file_dag.py`** — Refactorisé : `PythonOperator` avec SparkSession remplacé par `BashOperator` + `spark-submit`. Spark tourne désormais dans un processus séparé.
- **`local_list_files_dag.py`** — Migré vers TaskFlow API (`@dag` / `@task`). Imports métier déplacés à l'intérieur des tasks pour éviter l'exécution au parse.
- **`local_read_file_dag.py`** — Migré vers TaskFlow API. Les deux tâches (list + read) fusionnées en une seule (le job Spark requête lui-même la DB).
- `schedule_interval` (déprécié) remplacé par `schedule` dans tous les DAGs.

### Fixed

- Instantiation de `Extractor` au niveau module dans les DAGs (exécutée à chaque parse Airflow ~30s). Déplacée à l'intérieur des callables.

---

## [0.1.0] — 2024-12-18

### Added

- Structure initiale du projet : `pipeline/`, `utils/`, `storage/`, `dags/`, `config/`, `tests/`.
- `Extractor` : liste les fichiers par répertoire, extension, patterns include/exclude.
- `BaseFileReader` + `ReaderFactory` : lecture CSV, Parquet, Excel via Spark.
- `BaseProcessor` : transformations chaînables (dedup, cast, rename, fill_na…).
- `BaseWriter` + `PostgresWriter` + `HiveWriter` : écriture vers PostgreSQL (JDBC + SQLAlchemy) et Hive.
- `db_connection.py` / `functions_utils.py` : connexion PostgreSQL via SQLAlchemy, insert/select sur `file_list`.
- `docker-compose.yaml` : PostgreSQL 17 + Redis 7 pour le développement local.
- `utils/SQL/script_tables.sql` : schéma de la table `file_list`.
- Configs YAML par dataset : `imdb_config.yaml`, `orders_config.yaml`, `basic_reading_config.yaml`.
