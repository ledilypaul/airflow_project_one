# Contrôles qualité

Les contrôles sont **natifs** : des modèles Pydantic (`pipeline/config/quality.py`), un moteur en
Spark pur (`pipeline/quality/checks.py`) et son équivalent Polars (`pipeline/engine/polars/quality.py`,
P5-7, mêmes règles et mêmes résultats), sans Soda ni Great Expectations. Ils décident si la zone
`staging` d'un fichier est écrite.

## Déclarer des contrôles

Dans la config d'une source, `quality.checks` est une liste dont chaque élément est choisi par son
`type` :

| Type | Paramètres | Échoue quand… |
|---|---|---|
| `not_null` | `column` | la colonne contient des nuls |
| `unique` | `columns` | une combinaison de colonnes apparaît plus d'une fois (les lignes à clé nulle sont ignorées) |
| `accepted_values` | `column`, `values` | une valeur n'est pas dans la liste |
| `range` | `column`, `min` et/ou `max` | une valeur sort des bornes (inclusives ; colonne numérique) |
| `regex` | `column`, `pattern` | une valeur ne correspond pas au motif |
| `row_count` | `min` et/ou `max` | le nombre de lignes sort des bornes |

Chaque contrôle a un nom stable (`name`, ou un nom dérivé : `not_null(id)`, `unique(a,b)`,
`row_count`) et une `severity` : `error` (par défaut), `warn` ou `quarantine`
(voir [la quarantaine](#quarantaine-des-lignes-non-conformes)).

```yaml
quality:
  checks:
    - {type: not_null, column: id}
    - {type: unique, columns: [id], severity: warn}
    - {type: accepted_values, column: country, values: ["FR", "NO"], severity: warn}
    - {type: range, column: amount, min: 0}
    - {type: row_count, min: 1}
```

## Règles au chargement

- `quality` exige `storage.staging_path` : les contrôles décident si staging est écrit.
- Avec `columns_type`, chaque colonne nommée doit y être déclarée, et `range` exige un type
  numérique.
- Deux contrôles identiques, ou deux noms identiques, sont refusés.
- Les bornes sont des entiers 64 bits ou des nombres finis.

## Pièges

- **`accepted_values` ne prend que du texte**, comparé à la forme texte de la colonne. PyYAML lit du
  YAML 1.1 et convertit les scalaires non quotés : `NO`, `yes`, `on`, `off` deviennent des booléens,
  `007` devient 7, `0123` devient 83. Écrivez `"NO"`, `"007"`, `"true"`, `"1"`. Le contrôle est
  refusé sur une colonne déclarée `float` ou `double` : utilisez `range`.
- **Les nuls ne sont comptés que par `not_null`.** `NaN` n'est pas nul, mais `range` le compte hors
  bornes sur une colonne `float` ou `double`.
- **`regex` utilise `rlike` de Spark**, une correspondance *partielle* : ancrez le motif
  (`^...$`). Il doit compiler en Python sans syntaxe propre à Java ou à Python, et le job le compile
  encore en Java juste après le démarrage de Spark (code 5 si ça échoue). Pour une source
  `engine: polars`, la regex s'exécute en Rust (crate `regex`) : la config refuse au chargement
  les lookaround (`(?=`, `(?!`, `(?<=`, `(?<!`), les groupes atomiques et les références arrière,
  et n'exige rien du sous-ensemble Python/Java (`\p{L}` y est valide). Le reste de la syntaxe
  est vérifié par Polars au démarrage du job (`polars_regex_problems`, code 5, comme Java pour
  Spark).
- **Forme texte.** `accepted_values` et `regex` lisent la colonne comme Spark la convertit en
  texte, avec les deux moteurs : `true`, `2026-11-01 10:00:00.12`, `NaN`, `Infinity`. Seul écart :
  la notation scientifique des doubles (`1.0E10` chez Spark, `10000000000.0` chez Polars).

## Exécution

Les contrôles tournent sur les lignes **déjà nettoyées pour le staging** (lignes vides et doublons
exacts retirés) : une agrégation pour tous les contrôles par ligne et le nombre de lignes, plus un
`groupBy` par `unique`, sans jamais rapatrier de données (`collect`).

## Les statuts

| Statut | Sens |
|---|---|
| `pass` | aucune ligne en échec |
| `fail` | des lignes en échec, sévérité `error` |
| `warn` | des lignes en échec, sévérité `warn` |
| `quarantine` | des lignes en échec, écartées dans `quarantine/<table>` |
| `error` | le contrôle n'a pas pu s'exécuter (colonne absente, regex refusée, erreur Spark) ; `failed_rows` est nul |

Un contrôle est **bloquant** quand sa sévérité est `error` et son statut `fail` ou `error`, ou
quand sa sévérité est `quarantine` et son statut `error` (ses lignes ne pourraient pas être
écartées). Un `warn` ne bloque jamais, même en statut `error` (qui est alors journalisé au niveau
ERROR).

## Quand un contrôle bloque

1. Le **raw** est écrit quand même.
2. La partition `staging` du fichier est supprimée et **n'est pas réécrite**.
3. Le fichier devient `failed`, avec `quality checks failed: <nom>: <détail>; ...`.
4. Le job sort avec le code **6** à la fin si aucun fichier n'a échoué pour une autre raison
   (sinon 1). Airflow ne rejoue pas le code 6 : il est déterministe.

Si le **moteur** lui-même lève une erreur, c'est pareil (il échoue fermé), avec
`quality checks could not run: <cause>`, mais le job sort avec le code 1 : la cause peut être
passagère.

## Quarantaine des lignes non conformes

Sans quarantaine, une valeur qui ne se convertit pas entre en staging comme nulle, et une ligne
en échec d'un contrôle bloquant fait échouer tout le fichier. La section `quarantine` (P5-13),
optionnelle, écarte ces lignes et garde les autres :

```yaml
source:
  name: orders
  format: csv
  patterns: ["orders_*.csv"]
reader:
  options: {has_header: true}
  columns_type: {order_id: int, amount: double}
storage:
  format: parquet
  mode: overwrite
  raw_path: raw/
  staging_path: staging/
quarantine:
  max_ratio: 0.05   # défaut ; au-delà de 5 % de lignes écartées, le fichier échoue
quality:
  checks:
    - {type: not_null, column: order_id, severity: quarantine}
    - {type: range, column: amount, min: 0, severity: quarantine}
```

Une ligne est écartée dans deux cas :

- **valeur non convertible** (csv/txt avec `columns_type`) : un texte non vide que le moteur ne
  peut pas convertir dans le type déclaré. Raison : `conversion: amount='12,5' vers double` ;
- **contrôle `severity: quarantine`** (`not_null`, `accepted_values`, `range`, `regex`). Raison :
  le nom du contrôle. `unique` et `row_count` jugent le fichier entier : la sévérité y est
  refusée au chargement.

La section exige `storage.staging_path` et au moins un des deux cas ci-dessus. Avec Spark, les
options `mode` (autre que `PERMISSIVE`) et `columnNameOfCorruptRecord` sont refusées.

- Les autres contrôles (`error`, `warn`, `unique`, `row_count`) jugent les lignes **gardées**.
- Le **raw** garde toutes les lignes.
- `<LAKE_ROOT>/quarantine/<table>/` contient les colonnes déclarées en texte (la valeur
  d'origine pour une valeur non convertible), `quarantine_reasons`, `lake_file_id` et
  `lake_ingested_at`, partitionnées comme les autres zones. Un retry réécrit la partition.
- `quality/<table>` reçoit une ligne `check_type = quarantine` avec le nombre de lignes
  écartées.
- Jusqu'à `max_ratio` inclus, le fichier reste `processed`. **Au-delà**, il est `failed`
  (code 6), rien n'entre en staging **ni en quarantaine** : corrigez le fichier ou la config à
  partir du raw et du résultat dans `quality/<table>`.

Rien n'est réinjecté automatiquement, et les doublons ne vont pas en quarantaine.

## Où lire les résultats

`<LAKE_ROOT>/quality/<table>/` contient une ligne par contrôle, partitionnée par
`(lake_run_id, lake_source_file)` et réécrite par un retry. Quand une source a une zone staging, le
job supprime d'abord cette partition de résultats, qu'elle ait ou non une section `quality`. Si
l'écriture du staging échoue après des contrôles réussis, les résultats de cette tentative sont
retirés. Lisez les résultats **avec** le statut du fichier dans `file_list`.

Les dérives de schéma (P5-9) s'y ajoutent, une ligne par cas, avec `check_type = schema_drift` :
voir [](derive-de-schema.md).

## Dans le dépôt

- `examples/config/sources/imdb.yaml` déclare `not_null(id)` et `unique(id)` en `warn` pour un premier vrai
  run : à passer en `error` après vérification de `quality/movies` sur le vrai fichier
  (procédure dans `docs/architecture/2026-11-14-p2-6-phase2-followups.md`).
- `examples/config/sources/orders.yaml` déclare `not_null(order_id)`, `unique(order_id)` et `row_count min 1`,
  tous en `warn`.
- Les replis par extension n'ont aucun contrôle : ils n'ont pas de zone staging.
