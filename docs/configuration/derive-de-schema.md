# Dérive de schéma

Un fournisseur ajoute, retire, renomme ou déplace une colonne, ou change le format d'une valeur.
Avant de lire un fichier, le job compare son **schéma observé** au **schéma attendu** et applique la
politique de la source. Sans section `schema_drift`, les valeurs par défaut s'appliquent : un fichier
conforme est lu comme avant.

## Déclarer la politique

```yaml
source: {name: orders, format: csv, patterns: ["orders_*.csv"], engine: spark}
reader:
  options: {header: true, enforceSchema: false}
  columns_type: {order_id: long, country: string, amount: double}
storage: {format: parquet, mode: overwrite, raw_path: raw/, staging_path: staging/}
schema_drift:
  on_added: warn        # ignore | warn | fail
  on_removed: fail
  on_reordered: fail
  on_type_change: fail
```

Les valeurs ci-dessus sont les défauts. `extra="forbid"` : une clé ou une valeur inconnue est une erreur.

| Action | Effet |
|---|---|
| `ignore` | rien n'est signalé, le fichier est lu |
| `warn` | le fichier est lu (`processed`), la dérive est consignée dans `quality/<table>` (zone staging) |
| `fail` | le fichier est `failed` (code de sortie **7**), il n'est ni lu ni écrit ; la dérive est consignée |

Une politique autre que `fail` sur `on_reordered` exige une source csv/txt **avec en-tête** (`header:
true` pour Spark, `has_header` pour Polars, qui le vaut par défaut) : sans en-tête, les colonnes se
lisent par position.

## Les quatre cas

- **Colonne ajoutée** : présente dans le fichier, absente du schéma attendu. Acceptée, elle n'est
  **écrite nulle part** (ni raw ni staging) : elle est seulement listée dans la dérive, pour que le
  schéma de raw ne change pas d'un fichier à l'autre.
- **Colonne retirée** : attendue, absente du fichier. Acceptée, la colonne est écrite à `null` quand
  `columns_type` la déclare.
- **Colonnes réordonnées** : mêmes colonnes dans un autre ordre. Acceptées, elles sont lues **par
  leur nom** et écrites dans l'ordre déclaré.
- **Type incompatible** : **aucune** valeur non vide des 1 000 premières lignes ne se convertit dans
  le type attendu. Si une seule se convertit, ce n'est pas une dérive : les lignes fautives restent
  nulles à la lecture (c'est le rôle de la quarantaine, P5-13). Sans échantillon (Parquet, xlsx),
  deux types différents.

Un **renommage probable** (une colonne retirée et une ajoutée aux noms proches, similarité de nom
d'au moins 0,8) complète le message, par exemple `schema drift: removed [label]; added [labels]
(probable rename: label -> labels)`. Il ne déclenche aucune politique : seules la colonne retirée et
la colonne ajoutée en déclenchent une.

## Le schéma attendu

- Avec `reader.columns_type` (csv/txt) : les colonnes et types déclarés.
- Sinon (Parquet, xlsx, csv sans schéma) : le schéma du **dernier fichier `processed`** de la même
  source, gardé dans `file_list.observed_schema`. Le premier fichier d'une source sert de référence
  et ne déclenche rien. Pour une config de repli par extension (`config/defaults/`), qui lit des
  fichiers sans rapport sous un même nom de source, la référence est le dernier état **du même
  fichier**.

Sans `columns_type`, la référence est le schéma attendu **mis à jour** par chaque fichier `processed` :

- une colonne **ajoutée** acceptée n'y figure pas (elle n'est pas écrite) ;
- une colonne **retirée** acceptée y reste : quand elle revient, elle est lue et écrite comme avant, pas
  « ajoutée » ;
- un **élargissement** n'est pas une dérive, et la référence prend le type le plus large : `null` vers
  tout, `int` < `long` < `double`, `float` < `double`, `date` < `timestamp`, tout < `string` (Parquet et
  xlsx ; pour un CSV, un type devenu texte reste jugé sur les valeurs). Le chemin inverse (`double` vers
  `int` en Parquet) est un type incompatible.

Les configs de repli (`config/defaults/`, raw seul) font exception à « une colonne ajoutée n'est jamais
écrite » : le fichier y est lu tel quel, la colonne ajoutée est écrite, et la dérive est seulement
signalée.

## Options Spark et `enforceSchema`

Avec Spark, certaines options changent la lecture d'une valeur que l'observation ne suit pas : le type
des colonnes concernées n'est alors **pas jugé** (la structure l'est toujours) : `dateFormat` (colonnes
`date`), `timestampFormat` et `timestampNTZFormat` (`timestamp`), `nanValue`, `positiveInf`,
`negativeInf` (`float`, `double`), `locale` (tous les types numériques, `date`, `timestamp`).

Avec `header: true` et `columns_type`, Spark applique par défaut le schéma **par position** et ignore les
noms de l'en-tête (`enforceSchema: true`) : un fichier `identifiant,montant` est conforme à `{id, amount}`.
Seul `enforceSchema: false` fait lire (et comparer) par nom ; `on_reordered` autre que `fail` l'exige
alors, sous Spark, quand `columns_type` est déclaré.

## Ce qui est observé

Les 1 000 premières lignes, lues en texte avec les règles de conversion de Polars (celles de
Spark), pour les deux moteurs ; le schéma physique pour Parquet. Un fichier dont le schéma ne peut
pas être observé (chemin non local, encodage non UTF-8 sous Spark, échantillon illisible) est lu
comme avant, avec un avertissement `schema not observed, drift not checked`.

Voir aussi [](../exploitation/derive-de-schema.md).
