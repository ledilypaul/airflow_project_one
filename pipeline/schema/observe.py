"""Observation du schéma d'un fichier avant sa lecture typée (P5-9).

Commune aux deux moteurs (`Engine.observe_schema` l'appelle) : la parité est
obtenue par construction. Ni Spark ni Airflow ; Polars et pyarrow seulement.

- csv/txt : l'en-tête et les `SAMPLE_ROWS` premières lignes, lues en texte par
  `pl.scan_csv(n_rows=...)` (sortie déterministe, fichier non relu en entier).
  Pour chaque colonne, les types neutres dans lesquels au moins une valeur non
  vide se convertit (règles de `convert.from_text`, celles de la lecture
  Polars, qui reproduisent Spark), et le type inféré : le premier de
  `boolean, int, long, double, date, timestamp` où toutes les valeurs non
  vides se convertissent (`date` : et sans heure), sinon `string`.
- parquet : le schéma physique (pyarrow), sans lire de ligne.
- xlsx : les types de `pl.read_excel` sur les `SAMPLE_ROWS` premières lignes
  (approximation : les options Excel de Spark sont celles de pandas).

Chemin non local : `NotObservable` (Polars tenterait un accès réseau, sans les
identifiants de Spark). La liste des fichiers du projet est locale.
"""

import re

import polars as pl
import pyarrow.parquet as pq

from pipeline.config import SourceConfig
from pipeline.config.reader_options import SPARK_TO_POLARS_OPTIONS
from pipeline.config.types import NEUTRAL_TYPES
from pipeline.schema.convert import from_text
from pipeline.schema.model import Column, Schema

SAMPLE_ROWS = 1000
# Ordre d'inférence ; `float` n'est jamais inféré (même conversion que `double`).
INFERENCE_ORDER = ("boolean", "int", "long", "double", "date", "timestamp")

_DATE_ONLY = r"^\s*\+?\d{4}(-\d{1,2}(-\d{1,2})?)?\s*$"
_URI = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*://")
# Options CSV Polars qui décident où commence la donnée ; les autres (types,
# colonnes, projections) changeraient ce que l'échantillon contient.
_CSV_KEYS = frozenset(
    {
        "separator",
        "quote_char",
        "eol_char",
        "encoding",
        "has_header",
        "skip_rows",
        "skip_lines",
        "skip_rows_after_header",
        "comment_prefix",
        "null_values",
        "decimal_comma",
    }
)
_ARROW_TYPES = {t.arrow: name for name, t in NEUTRAL_TYPES.items()} | {"large_string": "string"}
_POLARS_TYPES = {t.polars: name for name, t in NEUTRAL_TYPES.items()}


class NotObservable(ValueError):
    """Le schéma de ce fichier ne peut pas être observé : le contrôle de dérive est sauté."""


def observe_file(path: str, config: SourceConfig) -> Schema | None:
    """Le schéma de `path`, ou None quand il n'y a rien à observer (fichier vide).

    Raises:
        NotObservable: chemin non local, ou option que l'observation ne sait pas suivre.
    """
    if _URI.match(path) and not path.startswith("file://"):
        raise NotObservable(f"{path}: chemin non local, schéma non observé")
    path = path.removeprefix("file://")
    fmt = config.source.format
    if fmt in ("csv", "txt"):
        return _observe_csv(path, config)
    if fmt == "parquet":
        return Schema(tuple(Column(f.name, _arrow_name(str(f.type))) for f in pq.read_schema(path)))
    return _observe_xlsx(path, config)


def _arrow_name(arrow: str) -> str:
    return "timestamp" if arrow.startswith("timestamp") else _ARROW_TYPES.get(arrow, arrow)


def _csv_options(config: SourceConfig) -> dict:
    options = dict(config.reader.options)
    if config.engine == "polars":
        return {k: v for k, v in options.items() if k in _CSV_KEYS}
    mapping = SPARK_TO_POLARS_OPTIONS["csv"]
    encoding = str(options.get("encoding", options.get("charset", "UTF-8")))
    if encoding.lower().replace("-", "") != "utf8":
        raise NotObservable(f"encodage {encoding!r} : l'observation lit de l'UTF-8")
    # Spark : sans `header`, la première ligne est une donnée.
    return {"has_header": False} | {
        mapping[k]: v for k, v in options.items() if k in mapping and mapping[k] in _CSV_KEYS
    }


def _spark_reads_by_position(config: SourceConfig) -> bool:
    """Spark avec `header` et un schéma déclaré, sans `enforceSchema: false` (son
    défaut est true) : le schéma est appliqué de force et les noms de l'en-tête
    sont ignorés (C-2). Les colonnes se nomment par position, comme sans en-tête."""
    if config.engine != "spark" or not config.reader.columns_type:
        return False
    options = {k.lower(): v for k, v in config.reader.options.items()}
    return options.get("enforceschema", True) is not False


def _observe_csv(path: str, config: SourceConfig) -> Schema | None:
    options = _csv_options(config)
    header = options.get("has_header", True)
    frame = pl.scan_csv(
        path,
        **options,
        infer_schema=False,
        n_rows=SAMPLE_ROWS,
        raise_if_empty=False,
        truncate_ragged_lines=True,
    ).collect()
    if not frame.columns:
        return None
    if header and not _spark_reads_by_position(config):
        names = frame.columns
    else:  # positionnel : les noms du YAML d'abord, puis ceux que le moteur donne
        declared = list(config.reader.columns_type or {})
        extra = (lambda i: f"_c{i}") if config.engine == "spark" else (lambda i: f"column_{i + 1}")
        names = [declared[i] if i < len(declared) else extra(i) for i in range(len(frame.columns))]
    return Schema(infer_columns(frame, names))


def infer_columns(frame: pl.DataFrame, names: list[str]) -> tuple[Column, ...]:
    """Le type de chaque colonne d'un échantillon lu en texte (aussi : onboarding, P5-5)."""
    typed = [t for t in NEUTRAL_TYPES if t != "string"]
    counts = frame.select(
        [
            (pl.nth(i).is_not_null() & (pl.nth(i) != "")).sum().alias(f"{i}:")
            for i in range(len(names))
        ]
        + [
            pl.nth(i).str.contains(_DATE_ONLY).sum().alias(f"{i}:date_only")
            for i in range(len(names))
        ]
        + [
            from_text(pl.nth(i), t).is_not_null().sum().alias(f"{i}:{t}")
            for i in range(len(names))
            for t in typed
        ]
    ).row(0, named=True)
    columns = []
    for i, name in enumerate(names):
        non_empty = counts[f"{i}:"]
        ok = {t for t in typed if counts[f"{i}:{t}"] > 0}
        if non_empty:
            ok.add("string")
        # Un `date` se lit aussi dans « 2026-11-01 10:00 » (Spark ignore l'heure) :
        # il faut que toutes les valeurs soient sans heure pour inférer `date`.
        inferred = next(
            (
                t
                for t in INFERENCE_ORDER
                if non_empty
                and counts[f"{i}:{t}"] == non_empty
                and (t != "date" or counts[f"{i}:date_only"] == non_empty)
            ),
            "string",
        )
        columns.append(Column(name, inferred, frozenset(ok), non_empty))
    return tuple(columns)


def _observe_xlsx(path: str, config: SourceConfig) -> Schema | None:
    options = dict(config.reader.options)
    if config.engine == "polars":
        read_options = {**options.pop("read_options", {}), "n_rows": SAMPLE_ROWS}
        frame = pl.read_excel(path, **options, read_options=read_options)
    else:  # pandas : `sheet_name` est un nom, ou une position qui compte depuis 0
        sheet = options.get("sheet_name")
        read = {"sheet_name": sheet} if isinstance(sheet, str) else {"sheet_id": (sheet or 0) + 1}
        frame = pl.read_excel(path, **read, read_options={"n_rows": SAMPLE_ROWS})
    if not frame.columns:
        return None
    return Schema(
        tuple(
            Column(name, _POLARS_TYPES.get(dtype.base_type().__name__, str(dtype)))
            for name, dtype in frame.schema.items()
        )
    )
