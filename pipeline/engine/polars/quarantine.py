"""Quarantaine des lignes non conformes par le moteur Polars (P5-13), mêmes
lignes et mêmes raisons que le moteur Spark (`pipeline/engine/spark/quarantine.py`) ;
les règles sont décrites dans `pipeline/quality/quarantine.py`.

Une valeur est non convertible quand son texte est non vide et que `from_text`
(`pipeline/schema/convert.py`, les règles de Spark) en fait un null : le texte est
lu avant la conversion, la valeur n'est donc pas à retrouver ailleurs.

Colonnes que `read_file(..., flag_conversions=True)` ajoute au `LazyFrame` :
`quarantine_reasons` (liste de raisons, vide pour une ligne conforme) et
`quarantine_source` (le texte d'origine de chaque colonne déclarée, `struct`, null
pour une ligne conforme : le coût mémoire ne porte que sur les lignes en échec).
"""

from collections.abc import Sequence
from decimal import Decimal

import polars as pl

from pipeline.config.quality import (
    QUARANTINE_COLUMNS,
    QUARANTINE_REASONS_COLUMN,
    QUARANTINE_SOURCE_COLUMN,
    QualityCheck,
)
from pipeline.config.types import resolve_column_type
from pipeline.engine.polars.quality import failing_row_condition, text_form
from pipeline.quality.quarantine import TEXT_LIMIT
from pipeline.schema.convert import from_text

_STRING_LIST = pl.List(pl.String)


def no_flags(frame: pl.LazyFrame) -> pl.LazyFrame:
    """Les colonnes d'une source que rien ne peut rendre non convertible
    (parquet, xlsx, csv sans `columns_type`) : aucune raison, aucun texte."""
    return frame.with_columns(
        pl.lit(pl.Series(QUARANTINE_REASONS_COLUMN, [[]], dtype=_STRING_LIST)),
        pl.lit(None, pl.String).alias(QUARANTINE_SOURCE_COLUMN),
    )


def flags(columns: Sequence[tuple[str, str, str]]) -> tuple[pl.Expr, pl.Expr]:
    """(raisons, texte d'origine) d'une lecture csv/txt typée ; `columns` : (nom
    déclaré, colonne texte lue, type déclaré) dans l'ordre des colonnes."""
    failed: list[tuple[pl.Expr, pl.Expr]] = []
    for name, source, declared in columns:
        text = pl.col(source)
        if resolve_column_type(declared).polars == "String":  # tout texte s'y convertit
            continue
        unconvertible = text.is_not_null() & (text != "") & from_text(text, declared).is_null()
        reason = pl.format(
            "conversion: {}='{}' vers {}",
            pl.lit(name),
            text.str.slice(0, TEXT_LIMIT),
            pl.lit(declared),
        )
        failed.append((unconvertible, reason))
    if failed:
        reasons = pl.concat_list([pl.when(c).then(r) for c, r in failed]).list.drop_nulls()
        any_failed = pl.any_horizontal([c for c, _ in failed])
    else:
        reasons = pl.lit(pl.Series([[]], dtype=_STRING_LIST))
        any_failed = pl.lit(False)
    source = pl.when(any_failed).then(pl.struct([pl.col(s).alias(n) for n, s, _ in columns]))
    return reasons.alias(QUARANTINE_REASONS_COLUMN), source.alias(QUARANTINE_SOURCE_COLUMN)


def declared_columns(frame: pl.LazyFrame) -> pl.LazyFrame:
    return frame.drop(*QUARANTINE_COLUMNS, strict=False)


def _java_float_text(text: str) -> str:
    """La forme de `Double.toString` / `Float.toString` de Java (celle du cast en
    texte de Spark), depuis la forme de Polars : scientifique hors de [1e-3, 1e7[."""
    value = Decimal(text)
    if not value.is_finite():  # NaN, Infinity : déjà la forme de Spark
        return text
    if value == 0 or Decimal("0.001") <= abs(value) < 10_000_000:
        plain = format(value, "f")
        return plain if "." in plain else f"{plain}.0"
    sign, digits, _ = value.as_tuple()
    mantissa = "".join(map(str, digits)).rstrip("0")
    return f"{'-' if sign else ''}{mantissa[0]}.{mantissa[1:] or '0'}E{value.adjusted()}"


def _texts(schema: pl.Schema, columns: Sequence[str], fields: set[str]) -> list[pl.Expr]:
    """Une colonne texte par colonne déclarée : le texte d'origine d'une ligne non
    convertible, sinon la forme texte de la valeur lue (celle de Spark)."""
    texts = []
    for name in columns:
        written = text_form(pl.col(name), schema[name])
        if schema[name].is_float():  # lignes écartées seulement : peu de valeurs
            written = written.map_elements(_java_float_text, return_dtype=pl.String)
        if name in fields:
            written = pl.coalesce(pl.col(QUARANTINE_SOURCE_COLUMN).struct.field(name), written)
        texts.append(written.alias(name))
    return texts


def split_unconvertible(frame: pl.LazyFrame) -> tuple[pl.LazyFrame, pl.LazyFrame]:
    """(lignes convertibles, lignes écartées) d'une lecture avec `flags`."""
    schema = frame.collect_schema()
    columns = [name for name in schema.names() if name not in QUARANTINE_COLUMNS]
    source = schema[QUARANTINE_SOURCE_COLUMN]
    fields = {f.name for f in source.fields} if isinstance(source, pl.Struct) else set()
    rejected_rows = pl.col(QUARANTINE_REASONS_COLUMN).list.len() > 0
    kept = frame.filter(~rejected_rows).select(columns)
    rejected = frame.filter(rejected_rows).select(
        *_texts(schema, columns, fields), pl.col(QUARANTINE_REASONS_COLUMN)
    )
    return kept, rejected


def split_failing(
    frame: pl.LazyFrame, checks: Sequence[QualityCheck]
) -> tuple[pl.LazyFrame, pl.LazyFrame]:
    """(lignes gardées, lignes écartées) selon les contrôles `quarantine`, avec le
    prédicat de `run_quality_checks` : une ligne écartée porte le nom de chaque
    contrôle qu'elle fait échouer."""
    schema = frame.collect_schema()
    failing = [failing_row_condition(schema, check).fill_null(False) for check in checks]
    reasons = pl.concat_list(
        [
            pl.when(c).then(pl.lit(check.check_name))
            for c, check in zip(failing, checks, strict=True)
        ]
    ).list.drop_nulls()
    rejected_rows = pl.any_horizontal(failing)
    columns = schema.names()
    kept = frame.filter(~rejected_rows)
    rejected = frame.filter(rejected_rows).select(
        *_texts(schema, columns, set()), reasons.alias(QUARANTINE_REASONS_COLUMN)
    )
    return kept, rejected


def union(frames: Sequence[pl.LazyFrame]) -> pl.LazyFrame:
    return pl.concat(list(frames))


def count(frame: pl.LazyFrame) -> int:
    return frame.select(pl.len()).collect().item()
