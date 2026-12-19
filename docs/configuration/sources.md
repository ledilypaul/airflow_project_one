# Configurer une source

Chaque source est décrite par un fichier YAML, validé au chargement par **un seul** modèle
Pydantic, `pipeline/config/models.py::SourceConfig`. Ce fichier suffit à obtenir un pipeline
d'ingestion : le DAG `ingest__<nom>` est **généré** depuis lui ([](../concepts/dags.md)). Le modèle refuse toute clé inconnue : une faute
de frappe est une erreur, jamais ignorée en silence.

:::{note}
La racine se choisit par `PIPELINE_CONFIG_ROOT` (chemin absolu, défaut `config/`). Sans dossier `defaults/` dans cette racine, les défauts par extension du moteur (`config/defaults/`) s'appliquent. `make demo` utilise `examples/config`.
:::

## Partir d'un fichier exemple

C'est la voie par défaut pour ajouter une source (P5-5) :

```bash
make onboard FILE=data/ventes_2026-12-01.csv NAME=ventes   # ENGINE=, OUTPUT=, FORCE=1
```

La commande lit un échantillon (1 000 lignes), écrit `config/sources/ventes.yaml` avec un
commentaire par choix, et liste les points à vérifier. Elle infère le format, le séparateur,
l'en-tête, l'encodage, les types et le motif (`ventes_*.csv`), et propose des contrôles en `warn`.
Relisez le fichier, ajustez-le, commitez-le : le DAG `ingest__ventes` apparaît au parsing suivant,
et `make dbt-codegen` produit le staging (csv/txt, les seuls avec `columns_type`).

- Un nom déjà pris, des motifs qui recouvrent ceux d'une autre source, des tables du lake
  imbriquées ou un fichier existant sans `FORCE=1` sont refusés.
- Un fichier latin-1 donne `engine: spark` et `ISO-8859-1`. Un fichier Windows-1252 (`€`, `’`,
  `œ`) ou en partie UTF-8 est refusé. Pour rester sur Polars, convertissez-le : `iconv -f ISO-8859-1 -t UTF-8 entree.csv > sortie.csv`.
- L'inférence ne voit que l'échantillon. Une colonne à zéros en tête reste en `string`.
- Les valeurs d'`accepted_values` viennent du fichier et seront commitées : vérifiez qu'aucune
  n'est une donnée personnelle.

Rien ne quitte la machine et aucun LLM n'est appelé.

## Un exemple complet

```yaml
source:
  name: orders                  # identifiant [a-z0-9_]+, unique ; nomme le DAG ingest__orders
  format: csv                   # csv | txt | parquet | xlsx : choisit le lecteur
  patterns: ["orders_*.csv"]    # fnmatch sur le NOM du fichier, insensible à la casse
  # engine: spark               # facultatif : spark | polars (voir « Le moteur d'une source »)

reader:
  options: {header: true, delimiter: ",", encoding: "UTF-8", enforceSchema: false}
  columns_type:                 # schéma explicite, csv/txt seulement, dans l'ordre du fichier
    order_id: int
    customer: string
    amount: double
    order_date: date

storage:                        # obligatoire : où le job écrit dans le lake
  table_name: orders            # facultatif, par défaut source.name
  format: parquet               # seule valeur acceptée
  mode: overwrite               # seule valeur acceptée (append est refusé : idempotence)
  raw_path: raw/
  staging_path: staging/        # facultatif : sans lui, pas de zone staging, raw seulement

quality:                        # facultatif, exige staging_path (voir « Contrôles qualité »)
  checks:
    - {type: not_null, column: order_id}

listing:                        # facultatif : où chercher les fichiers (voir « Le DAG de la source »)
  directories: ["./data/"]      # défaut : default_directories de config/pipeline.yaml
  exclude: ["*_old.csv"]        # motifs fnmatch sur le nom, retirés du listing
schedule: "0 6 * * *"           # cron (UTC), preset (@daily) ou null : lancement manuel
retries: 2                      # facultatif, 1 par défaut
tags: [finance]                 # facultatif : étiquettes du DAG dans l'interface
```

## Où vivent les configs

| Dossier | Contenu |
|---|---|
| `config/sources/*.yaml` | une config **dédiée** par source, la vôtre (vide dans le dépôt). Les exemples `orders.yaml` et `imdb.yaml` sont dans `examples/config/sources/` |
| `config/defaults/*.yaml` | le **repli** par extension (`*.csv`, `*.txt`, `*.xlsx`, `*.parquet`), avec le même modèle |
| `config/pipeline.yaml` | les répertoires listés **par défaut** (`default_directories`) ; la racine de config peut avoir le sien |

Une source dédiée décrit un seul format : ses motifs incluent l'extension (`orders_*.csv`, pas
`orders_*`). Un fichier IMDB au format `.parquet` prend donc le repli `default_parquet` au lieu
d'être lu comme un CSV.

## Le DAG de la source

Les clés `listing`, `schedule`, `retries` et `tags` ne servent pas à la lecture : elles règlent le
DAG `ingest__<source.name>`.

- **Quels fichiers.** Le listing garde, dans chaque répertoire de `listing.directories` (non
  récursif), les fichiers dont le **nom** correspond à `source.patterns`, moins `listing.exclude`.
  Les motifs d'inclusion restent `source.patterns` : une seule source de vérité. Sans
  `listing.directories`, la source prend `default_directories` de `pipeline.yaml` (`./data/`,
  relatif au répertoire de lancement du worker). Un répertoire qui n'existe pas fait échouer le
  listing : ce n'est pas un listing vide.
- **Quand.** `schedule` est une expression cron à cinq champs (fuseau UTC), un preset Airflow
  (`@hourly`, `@daily`, `@weekly`, `@monthly`, `@quarterly`, `@yearly`, `@once`) ou `null`, le
  défaut : le DAG ne part qu'à la main. Airflow vérifie la syntaxe fine : un cron refusé
  (`99 99 * * *`) donne un DAG `invalid_source__<fichier>`, pas une erreur d'import.
- **Combien de reprises.** `retries` (0 à 10, défaut 1) vaut pour les tâches du DAG ; les codes de
  sortie déterministes du job ne sont jamais rejoués.
- **Le nom est un identifiant.** `source.name` : lettres minuscules, chiffres et `_`, 100
  caractères au plus ; il devient le `dag_id` (`ingest__<nom>`), l'Asset (`lake_staging__<nom>`) et
  la valeur de `file_list.source_name`. `unmatched` est réservé (DAG des fichiers sans source).
- **Les fichiers sans source.** Ceux qu'aucune source dédiée ne réclame passent par le DAG
  `ingest__unmatched`, qui les lit avec le repli de leur extension : zone raw seulement.
- **Une config invalide** ne casse pas les autres DAGs : elle donne un DAG
  `invalid_source__<fichier>` dont la tâche échoue avec le message de validation.

## Quelle config pour quel fichier ?

`SourceRegistry.match` raisonne sur le **nom** du fichier, en minuscules :

1. les sources dédiées d'abord : exactement une correspondance gagne ; **deux ou plus** lèvent une
   `AmbiguousConfigError` qui les nomme ;
2. sinon les replis, avec la même règle ;
3. sinon une `NoMatchingConfigError` : le job marque le fichier `failed`.

Il n'y a **pas de format par défaut** : une extension inconnue est une erreur, pas une lecture CSV.

## Le moteur d'une source

`source.engine` vaut `spark` ou `polars`. Absent, il vient de la variable d'environnement
`PIPELINE_DEFAULT_ENGINE`, puis de **`polars`** (depuis P5-8 ; `spark` avant). Le moteur décide de ce
qui est valide dans la config : les options de `reader.options` et la syntaxe des regex qualité. Il
s'applique à **chaque** config sans moteur déclaré. Les replis de `config/defaults/` déclarent
`engine: polars`, et les sources d'exemple le leur : ils restent valides quel que soit le défaut.
Une source Spark existante sans `engine` doit donc déclarer `engine: spark`, ou l'installation
garder `PIPELINE_DEFAULT_ENGINE=spark`.

:::{note}
Le DAG d'une source lance le job de son moteur : `spark_read_files` ou `polars_read_files`
(P5-8). Le job Polars (`uv run python -m pipeline.jobs.polars_job --run-id=<id>`) écrit le même
lake que Spark. Un job ne lit que les sources de son moteur : il marque `failed` les fichiers des
autres.
:::

La config n'importe ni PySpark ni Polars : on la charge, au parsing d'un DAG par exemple, sans
moteur installé.

### Les ressources d'une source Polars : `execution`

Sur Kubernetes (KubernetesExecutor), le pod de la tâche Polars reçoit les ressources de
`execution`. Un autre exécuteur les ignore. La mémoire est demandée **et** plafonnée (un dépassement
tue le pod, pas le nœud) ; le CPU est seulement demandé (jamais bridé). Refusé pour une source Spark :
ses ressources viennent du `spark-defaults.conf` de l'environnement.

```yaml
source: {name: orders_polars, format: csv, patterns: ["polars_orders_*.csv"], engine: polars}
reader: {options: {has_header: true}}
storage: {format: parquet, mode: overwrite, raw_path: raw/}
execution:
  memory: 4Gi   # 512Mi, 4Gi... (quantité Kubernetes)
  cpu: "2"      # 2, 500m...
```

## Les options de lecture

`reader.options` est interprété selon le moteur de la source. Il est vérifié contre une **liste
blanche par (moteur, format)** (`pipeline/config/reader_options.py`, qui cite ses sources) : c'est
ce qui refuse `infer_schema` quand Spark attend `inferSchema`.

**Moteur `spark`** : passé tel quel à Spark (csv, txt et parquet, valeurs scalaires) ou à
`pyspark.pandas.read_excel` (xlsx).

- **Alias.** Déclarer les deux d'une paire (`sep` et `delimiter`, `encoding` et `charset`) est
  refusé : Spark n'en garderait qu'un, sans le dire.
- **Types.** Les options booléennes, entières et numériques sont typées : `header: "yes"` est une
  erreur de validation, écrivez `header: true`.
- **Pas de valeur cachée.** Une option absente du YAML prend le défaut de Spark ou de pandas (par
  exemple `header=false` en CSV).
- `xls` n'est pas pris en charge (`xlrd` n'est pas installé).

**Moteur `polars`** : les noms de `pl.scan_csv`, `pl.scan_parquet` et `pl.read_excel` (Polars
2.2.0). Une option peut être `null` (`infer_schema_length: null`) ou une liste (`null_values`). Les
options typées le sont aussi (`has_header: "yes"` est refusé), et `encoding` n'accepte que `utf8` et
`utf8-lossy`, comme `scan_csv`.

Une option **Spark** déclarée sur une source Polars est refusée avec le nom de son équivalent quand
il est établi :

| Spark (csv, txt) | Polars | | pandas (xlsx) | Polars |
|---|---|---|---|---|
| `sep`, `delimiter` | `separator` | | `header` | `has_header` |
| `header` | `has_header` | | `usecols` | `columns` |
| `quote` | `quote_char` | | `dtype` | `schema_overrides` |
| `comment` | `comment_prefix` | | | |
| `nullValue` | `null_values` | | | |
| `inferSchema` | `infer_schema` | | | |
| `lineSep` | `eol_char` | | | |

L'équivalence est celle du **nom** : la sémantique peut différer (`header` pandas est un indice de
ligne, `has_header` un booléen). Une option Spark absente de ce tableau n'a pas d'équivalent établi
et le message le dit.

## Le schéma explicite : `columns_type`

Les types sont **neutres**, communs à tous les moteurs ; la table de `pipeline/config/types.py`
(`NEUTRAL_TYPES`) donne pour chacun son nom chez Spark, Polars, DuckDB et Arrow :

| Type YAML | Spark | Polars | DuckDB (contrat dbt) | Arrow |
|---|---|---|---|---|
| `string` | `StringType` | `String` | `VARCHAR` | `string` |
| `int` (alias `integer`) | `IntegerType` (32 bits) | `Int32` | `INTEGER` | `int32` |
| `long` | `LongType` (64 bits) | `Int64` | `BIGINT` | `int64` |
| `float` | `FloatType` | `Float32` | `FLOAT` | `float` |
| `double` | `DoubleType` | `Float64` | `DOUBLE` | `double` |
| `boolean` | `BooleanType` | `Boolean` | `BOOLEAN` | `bool` |
| `date` | `DateType` | `Date` | `DATE` | `date32[day]` |
| `timestamp` | `TimestampType` | `Datetime` | `TIMESTAMP` | `timestamp[ns]` |

Une colonne d'identifiants qui dépasse 2³¹ se déclare `long` (`int` reste sur 32 bits). La
conversion en objets de moteur se fait dans le moteur (`pipeline/engine/spark/types.py`).

**Même résultat avec les deux moteurs.** Avec Polars, le fichier est lu en texte puis converti
selon les règles de Spark : une valeur non convertible devient null, `""` devient null, un `double`
accepte des espaces autour, `NaN` et `Infinity` mais pas `nan`, une `date` accepte `2026-11` ou
une heure à la suite. Un `timestamp` sans décalage est pris en **UTC** par les deux moteurs. Sont lus null par Polars, mais pas par Spark : les nombres hexadécimaux, les
années hors de 4 chiffres et les fuseaux nommés (`UTC`, `Europe/Paris`). Polars compare toujours
l'en-tête aux colonnes déclarées, comme Spark avec `enforceSchema: false`.

Seuls les types **atomiques** sont acceptés : le lecteur CSV de Spark ne sait pas lire un tableau, une map ni une
structure. Une colonne de liste comme `genre_list` (IMDB) est donc lue en `string`, puis découpée
plus tard.

Le schéma est **positionnel** : gardez l'ordre des colonnes du fichier (Spark ignore alors
`inferSchema`). Avec `enforceSchema: false`, Spark compare aussi l'en-tête de chaque fichier aux noms
déclarés (nombre et noms, casse ignorée) et fait échouer le fichier sur un écart, au lieu de lire
un autre format avec des colonnes décalées ou nulles.

## Ce que la validation refuse

Les erreurs d'un même fichier sont agrégées dans **une** `ConfigError`, qui nomme chaque fichier YAML
et chaque chemin de champ (`reader.options.infer_schema: ...`). Au chargement, elle refuse aussi :

- un `source.name` en double, ou qui n'est pas un identifiant (`[a-z0-9_]+`) ;
- des tables du lake imbriquées (entre le raw et le staging d'une source, ou entre sources ; la
  casse est ignorée) ;
- un `raw_path` ou `staging_path` qui commence par `quality/` (réservé aux résultats).

Le job charge le registre **avant** de démarrer Spark et sort avec le code 5 si quelque chose
cloche : toutes les lignes du listing sont alors marquées `failed` ([](../concepts/job-spark.md)).

## Les lecteurs

`CSVReader`, `ParquetReader` et `ExcelReader` implémentent tous `read(path, config)` et rendent un
DataFrame Spark. Ils n'héritent pas de `BaseFileReader`, qui est le **routeur** : il charge le
registre une fois (depuis `DEFAULT_CONFIG_ROOT`, résolu depuis le code et non depuis le répertoire
courant), trouve la config du fichier, puis demande à `ReaderFactory` le lecteur de son format.
`ExcelReader` importe `pyspark.pandas` dans `read()` : lire un CSV ne doit pas le charger.

## La couche staging dbt

`make dbt-codegen` écrit, pour chaque source qui a `storage.staging_path: staging/` et
`reader.columns_type`, la table dbt, le modèle `stg_<table>__current` et son contrat dans
`transform/models/staging/generated/`. Il lit `config/`, `examples/config/` et
`PIPELINE_CONFIG_ROOT`. Commitez le résultat : `make check` échoue s'il n'est pas à jour.

- Sans `columns_type`, ou avec un autre `staging_path`, la source est ignorée avec un
  avertissement.
- `dbt: {generate: false}` : la table dbt reste déclarée, vous écrivez le modèle (hors de
  `generated/`).
- La table doit s'écrire `[A-Za-z0-9_]+` ; les noms de colonnes ne contiennent ni accolade ni `"`.

## Ajouter une source

1. Créez `config/sources/<nom>.yaml`, avec des motifs qui ne recouvrent ceux d'aucune autre source
   dédiée et une section `storage` dont les tables ne contiennent ni ne sont contenues dans celles
   d'une autre.
2. Vérifiez :
   ```bash
   uv run pytest tests/unit/config                       # paramétré sur chaque YAML présent
   uv run pytest tests/unit/file_reader -k synthetic     # lit un fichier synthétique
   ```
3. Si la liste blanche refuse une option légitime, ajoutez-la à `reader_options.py` **avec sa source
   de documentation** (et, si elle n'est pas du texte, à `SPARK_OPTION_TYPES` ou
   `POLARS_OPTION_TYPES`).
4. Pour un nouveau **format**, il faut un lecteur, une entrée dans `READER_CLASSES` et `FileFormat`
   (qui doivent rester égaux : un test le vérifie), une liste blanche et un test.

5. Dépausez `ingest__<nom>` (les DAGs d'Airflow démarrent en pause) : il apparaît au prochain
   parsing, sans autre code à écrire. Sans `schedule`, lancez-le à la main.

Les fichiers à lire se règlent dans le même YAML (`listing`, `source.patterns`) : il n'y a plus de
fichier de listing à part.

## Exporter vers Postgres

Une source peut recopier son staging dans une ou plusieurs tables Postgres (P5-11) :

```yaml
exports:
  - type: postgres
    connection_id: warehouse_pg   # Connection Airflow : la seule source des identifiants
    table: analytics.orders       # créée si absente ; le schéma doit exister
    mode: snapshot                # snapshot (défaut) | upsert
  - type: postgres
    connection_id: warehouse_pg
    table: orders_by_id
    mode: upsert
    keys: [order_id]
```

La tâche `export_postgres` du DAG `ingest__<source>` tourne après la lecture, avec les deux
moteurs, pour les fichiers `processed` du run. Elle exige `staging_path` et `columns_type`
(csv/txt), et un lac local.

- La table a les colonnes de `columns_type`, plus `lake_source_file` et `lake_file_id`.
- `snapshot` remplace les lignes du même fichier source. Une relance donne le même état.
- `upsert` insère ou met à jour par `keys` ; entre deux fichiers, le plus récent gagne. Une ligne
  retirée d'un fichier reste dans la table. Une clé vide, ou en double dans un même fichier, fait
  échouer la tâche.
- Une table existante dont les colonnes ou les types diffèrent est refusée : aucune migration.
- Tout ou rien par table ; avec plusieurs exports, les précédents restent faits si un suivant
  échoue, et la relance les refait à l'identique.

## Faire expliquer les dérives par un LLM

Une source peut demander une explication quand un fichier dérive (P5-10). C'est optionnel et
local par défaut (Ollama) :

```yaml
llm:
  provider: ollama                  # ollama (défaut) | openai (API compatible)
  model: llama3.1
  base_url: http://127.0.0.1:11434  # http seulement vers la machine locale, https sinon
  api_key_env: LLM_API_KEY          # nom d'une variable du worker, jamais la clé
  timeout: 60
```

La tâche `explain_drift` tourne après la lecture, même si elle a échoué sur une dérive. Elle
envoie au modèle les seuls noms de colonnes, types et types de dérive, jamais une ligne de
données. Elle publie une explication et un correctif YAML proposé dans le log et dans
`<LAKE_ROOT>/drift_reports/<table>/`. Rien n'est appliqué : le correctif passe par une PR. Elle
ne fait jamais échouer le run (un avertissement suffit). Elle exige `staging_path` et un lac
local. Les noms de colonnes viennent du fichier : le modèle peut être induit en erreur par un
en-tête hostile, d'où une simple proposition à relire.
