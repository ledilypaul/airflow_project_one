"""Quarantaine des lignes non conformes par le moteur Spark (P5-13), mêmes lignes
et mêmes raisons que le moteur Polars (`pipeline/engine/polars/quarantine.py`) ;
les règles sont décrites dans `pipeline/quality/quarantine.py`.

Valeurs non convertibles. La conversion est celle de Spark lui-même, quelles que
soient les options (`dateFormat`, `locale`, `nanValue`...) : une ligne conforme au sens
de Spark n'est jamais écartée. Le fichier est lu une fois, en mode `PERMISSIVE` avec
`columnNameOfCorruptRecord` ; Spark y met le texte brut de chaque ligne qu'il n'a pas
pu lire entièrement. Ce n'est qu'un **filtre** : il marque aussi une ligne trop courte
ou trop longue, que Spark lit sans erreur (colonnes manquantes à null, excédent
ignoré), et ce qu'il marque dépend des colonnes que la requête demande (élagage des
colonnes, filtres poussés dans le parseur). Le critère est donc posé colonne par
colonne sur le texte de la ligne marquée, relu avec les mêmes options de découpage
(`from_csv`, tout en texte : aucune conversion ne peut y échouer) : la valeur lue est
nulle et son texte n'est ni vide ni la valeur nulle déclarée. Les colonnes demandées
ici sont toutes les colonnes déclarées, dans la même requête : rien n'est élagué.

Ajoute au DataFrame lu `quarantine_reasons` (`array<string>` non nulle, vide pour une
ligne conforme) et `quarantine_source` (`struct` du texte d'origine de chaque colonne,
null pour une ligne conforme).
"""

from collections.abc import Mapping, Sequence
from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructType

from pipeline.config.quality import (
    QUARANTINE_COLUMNS,
    QUARANTINE_REASONS_COLUMN,
    QUARANTINE_SOURCE_COLUMN,
    QualityCheck,
)
from pipeline.config.types import resolve_column_type
from pipeline.quality.checks import failing_row_condition
from pipeline.quality.quarantine import TEXT_LIMIT

# Colonne où Spark met le texte d'une ligne non lue ; retirée avant la sortie.
CORRUPT_COLUMN = "__quarantine_record"

# Options qui décident du découpage d'une ligne en colonnes (les autres, de
# conversion, de lecture du fichier ou de l'en-tête, ne servent pas à relire du texte).
_TOKEN_OPTIONS = frozenset(
    name.lower()
    for name in (
        "sep",
        "delimiter",
        "quote",
        "escape",
        "charToEscapeQuoteEscaping",
        "nullValue",
        "emptyValue",
        "ignoreLeadingWhiteSpace",
        "ignoreTrailingWhiteSpace",
        "unescapedQuoteHandling",
        "maxCharsPerColumn",
        "maxColumns",
    )
)


def quoted(name: str) -> Column:
    # Backquotes : `a.b` est un nom de colonne, pas le champ b d'une struct a.
    return F.col("`" + name.replace("`", "``") + "`")


def _ddl_name(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _option_text(value: object) -> str:
    return str(value).lower() if isinstance(value, bool) else str(value)


def reasons_and_source(
    frame: DataFrame, columns_type: Mapping[str, str], options: Mapping[str, object]
) -> tuple[Column, Column]:
    """(raisons, texte d'origine) d'un DataFrame lu avec `CORRUPT_COLUMN`."""
    token_options = {
        key: _option_text(value) for key, value in options.items() if key.lower() in _TOKEN_OPTIONS
    }
    tokens = F.from_csv(
        F.col(CORRUPT_COLUMN),
        ", ".join(f"{_ddl_name(name)} STRING" for name in columns_type),
        token_options,
    )
    failed = []
    for name, declared in columns_type.items():
        if resolve_column_type(declared).spark == "StringType":  # tout texte s'y convertit
            continue
        text = tokens.getField(name)
        failed.append(
            F.when(
                quoted(name).isNull() & text.isNotNull() & (text != ""),
                F.concat(
                    F.lit(f"conversion: {name}='"),
                    F.substring(text, 1, TEXT_LIMIT),
                    F.lit(f"' vers {declared}"),
                ),
            )
        )
    # `array_compact` : liste non nulle, éléments non nuls (même schéma Parquet que Polars).
    reasons = F.array_compact(F.array(*failed).cast("array<string>"))
    return reasons, F.when(F.size(reasons) > 0, tokens)


def no_flags(frame: DataFrame) -> DataFrame:
    """Les colonnes d'une source que rien ne peut rendre non convertible (parquet,
    xlsx, csv sans `columns_type`) : aucune raison, aucun texte."""
    empty = F.array_compact(F.array().cast("array<string>"))
    return frame.withColumn(QUARANTINE_REASONS_COLUMN, empty).withColumn(
        QUARANTINE_SOURCE_COLUMN, F.lit(None).cast(StringType())
    )


def declared_columns(frame: DataFrame) -> DataFrame:
    return frame.drop(*QUARANTINE_COLUMNS)


def _texts(frame: DataFrame, columns: Sequence[str], fields: set[str]) -> list[Column]:
    """Une colonne texte par colonne déclarée : le texte d'origine d'une ligne non
    convertible, sinon la forme texte de la valeur lue."""
    texts = []
    for name in columns:
        written = quoted(name).cast("string")
        if name in fields:
            written = F.coalesce(F.col(QUARANTINE_SOURCE_COLUMN).getField(name), written)
        texts.append(written.alias(name))
    return texts


def split_unconvertible(frame: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(lignes convertibles, lignes écartées) d'un DataFrame lu avec `reasons_and_source`."""
    columns = [c for c in frame.columns if c not in QUARANTINE_COLUMNS]
    source = frame.schema[QUARANTINE_SOURCE_COLUMN].dataType
    fields = set(source.fieldNames()) if isinstance(source, StructType) else set()
    rejected_rows = F.size(F.col(QUARANTINE_REASONS_COLUMN)) > 0
    kept = frame.where(~rejected_rows).select(*[quoted(c) for c in columns])
    rejected = frame.where(rejected_rows).select(
        *_texts(frame, columns, fields), F.col(QUARANTINE_REASONS_COLUMN)
    )
    return kept, rejected


def split_failing(frame: DataFrame, checks: Sequence[QualityCheck]) -> tuple[DataFrame, DataFrame]:
    """(lignes gardées, lignes écartées) selon les contrôles `quarantine`, avec le
    prédicat de `run_quality_checks` : une ligne écartée porte le nom de chaque
    contrôle qu'elle fait échouer."""
    failing = [F.coalesce(failing_row_condition(frame, check), F.lit(False)) for check in checks]
    reasons = F.array_compact(
        F.array(
            *[F.when(c, F.lit(check.check_name)) for c, check in zip(failing, checks, strict=True)]
        )
    )
    rejected_rows = reduce(lambda a, b: a | b, failing)
    rejected = frame.where(rejected_rows).select(
        *_texts(frame, frame.columns, set()), reasons.alias(QUARANTINE_REASONS_COLUMN)
    )
    return frame.where(~rejected_rows), rejected


def union(frames: Sequence[DataFrame]) -> DataFrame:
    return reduce(lambda a, b: a.unionByName(b), frames)


def count(frame: DataFrame) -> int:
    return frame.count()
