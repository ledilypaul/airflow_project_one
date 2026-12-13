"""Écrit la config d'une source à partir d'un fichier exemple (P5-5).

Polars seulement, même pour une source Spark : ni Airflow ni Spark, aucune donnée
ne quitte la machine. Les types sont inférés avec les règles de lecture des jobs
(`pipeline/schema/`), donc un type proposé se relit sans valeur perdue sur
l'échantillon. Usage : `scripts/onboard_source.py`, `make onboard`.
"""

import codecs
import csv
import io
import re
from collections import Counter
from dataclasses import dataclass, field
from decimal import Decimal
from functools import cache
from pathlib import Path

import fastexcel
import polars as pl
import yaml
from pydantic import ValidationError

from pipeline.config.engine import default_engine
from pipeline.config.models import SchemaDriftSection, SourceConfig
from pipeline.config.registry import LoadedConfig, SourceRegistry, lake_target_conflicts
from pipeline.schema.observe import SAMPLE_ROWS, infer_columns

FORMATS = {".csv": "csv", ".txt": "txt", ".parquet": "parquet", ".xlsx": "xlsx"}
SEPARATORS = (",", ";", "\t", "|")
# Valeurs proposées en `accepted_values` : elles seront commitées.
MAX_VALUES, MAX_VALUE_LENGTH = 10, 30
_SNIFF_ROWS = 100


class OnboardingError(ValueError):
    """La config ne peut pas être écrite ; le message dit quoi faire."""


@dataclass
class Draft:
    config: dict
    text: str
    warnings: list[str] = field(default_factory=list)


@dataclass
class _Sample:
    """L'échantillon : une colonne texte ou typée par colonne du fichier."""

    frame: pl.DataFrame
    types: dict[str, str]
    options: dict
    engine: str


def onboard(path: Path, name: str, engine: str | None = None) -> Draft:
    """La config proposée pour `path` : dictionnaire validé, texte YAML et points à vérifier.
    Déterministe : le même fichier donne le même texte."""
    path = Path(path)
    file_format = FORMATS.get(path.suffix.lower())
    if file_format is None:
        raise OnboardingError(f"{path.name} : extension attendue parmi {', '.join(FORMATS)}")
    if not path.is_file():
        raise OnboardingError(f"fichier introuvable : {path}")
    warnings: list[str] = []
    try:
        if file_format in ("csv", "txt"):
            sample = _csv_sample(path, engine, warnings)
        else:
            sample = _typed_sample(path, file_format, engine or default_engine(), warnings)
    except (pl.exceptions.PolarsError, csv.Error, fastexcel.FastExcelError) as exc:
        raise OnboardingError(f"{path.name} illisible : {str(exc).splitlines()[0]}") from exc
    if sample.frame.height == 0:
        raise OnboardingError(f"{path.name} : aucune ligne de données, rien à inférer")
    bad = [n for n in sample.frame.columns if not n.strip() or not n.isprintable()]
    if bad:
        raise OnboardingError(
            f"nom(s) de colonne vide(s) ou non imprimable(s) {bad!r} : les nommer dans le fichier"
        )

    config: dict = {
        "source": {
            "name": name,
            "format": file_format,
            "patterns": [_pattern(path)],
            "engine": sample.engine,
        },
        "reader": {"options": sample.options},
        "storage": {
            "format": "parquet",
            "mode": "overwrite",
            "raw_path": "raw/",
            "staging_path": "staging/",
        },
    }
    if file_format in ("csv", "txt"):
        config["reader"]["columns_type"] = sample.types
    checks, ranges = _checks(sample)
    config["quality"] = {"checks": [check for check, _ in checks]}
    config["schema_drift"] = SchemaDriftSection().model_dump()
    _validate(config)
    text = _render(config, path, sample, checks, ranges)
    if yaml.safe_load(text) != config:  # filet : le YAML écrit est la config validée
        raise OnboardingError("le YAML rendu diffère de la config validée (bogue)")
    return Draft(config, text, warnings)


def _validate(config: dict) -> SourceConfig:
    try:
        return SourceConfig.model_validate(config)
    except ValidationError as exc:
        details = "\n".join(f"  - {'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors())
        raise OnboardingError(f"config proposée invalide :\n{details}") from exc


# -- lecture de l'échantillon -------------------------------------------------


def _is_utf8(path: Path) -> bool:
    decoder = codecs.getincrementaldecoder("utf-8")()
    try:
        with path.open("rb") as file:
            while chunk := file.read(1 << 20):
                decoder.decode(chunk)
        decoder.decode(b"", final=True)
    except UnicodeDecodeError:
        return False
    return True


def _separator(text_rows: str, warnings: list[str]) -> str:
    """Le séparateur qui donne le nombre de champs le plus régulier."""
    scores = []
    for separator in SEPARATORS:
        reader = csv.reader(io.StringIO(text_rows), delimiter=separator)
        widths = [len(row) for _, row in zip(range(_SNIFF_ROWS), reader, strict=False) if row]
        if not widths:
            continue
        width, count = Counter(widths).most_common(1)[0]
        if width > 1:
            scores.append(((count / len(widths), width), separator))
    if not scores:
        warnings.append("aucun séparateur trouvé : fichier lu comme une seule colonne")
        return ","
    best = max(score for score, _ in scores)
    tied = [separator for score, separator in scores if score == best]
    if len(tied) > 1:
        warnings.append(f"séparateur ambigu entre {tied!r} : {tied[0]!r} retenu")
    return tied[0]


def _has_header(rows: pl.DataFrame) -> bool:
    """La première ligne est un en-tête si aucune de ses valeurs n'est un nombre, une
    date ou un booléen. Un fichier tout en texte est donc supposé avoir un en-tête."""
    first = rows.head(1)
    return all(c.type == "string" for c in infer_columns(first, first.columns))


def _refuse_false_latin1(path: Path, data: bytes) -> None:
    """Le repli ISO-8859-1 n'est sûr que pour du latin-1 : Windows-1252 (`€`, `’`, `œ`,
    octets 0x80-0x9F) ou un fichier en partie UTF-8 seraient altérés sans erreur."""
    mixed = any(c > "\x7f" and c != "\ufffd" for c in data.decode("utf-8", errors="replace"))
    if mixed:
        raise OnboardingError(
            f"{path.name} mélange UTF-8 et un autre encodage : le réécrire entièrement en UTF-8"
        )
    if re.search(rb"[\x80-\x9f]", data):
        raise OnboardingError(
            f"{path.name} est probablement en Windows-1252, que Spark ne lit pas : le convertir "
            "(iconv -f WINDOWS-1252 -t UTF-8)"
        )


def _csv_sample(path: Path, engine: str | None, warnings: list[str]) -> _Sample:
    with path.open("rb") as file:
        start = file.read(4)
    if start.startswith((codecs.BOM_UTF16_LE, codecs.BOM_UTF16_BE)):
        raise OnboardingError(f"{path.name} est en UTF-16 : le convertir en UTF-8")
    source: Path | bytes = path
    encoding = "UTF-8"
    if not _is_utf8(path):
        data = path.read_bytes()
        _refuse_false_latin1(path, data)
        if engine == "polars":
            raise OnboardingError(
                f"{path.name} n'est pas en UTF-8 et Polars ne lit que l'UTF-8 : le convertir "
                "(iconv -f ISO-8859-1 -t UTF-8) ou utiliser ENGINE=spark"
            )
        engine, encoding = "spark", "ISO-8859-1"
        source = data.decode("latin-1").encode()
        warnings.append(
            "encodage : pas de l'UTF-8, repli sur ISO-8859-1 avec engine: spark "
            "(à vérifier ; convertir le fichier en UTF-8 permet de rester sur Polars)"
        )
    engine = engine or default_engine()

    if isinstance(source, bytes):
        head = source[: 1 << 16].decode("utf-8", errors="ignore")
    else:
        with path.open(encoding="utf-8-sig", errors="ignore", newline="") as file:
            head = file.read(1 << 16)
    separator = _separator(head, warnings)

    def read(has_header: bool) -> pl.DataFrame:
        return pl.read_csv(
            source,
            separator=separator,
            has_header=has_header,
            infer_schema=False,
            n_rows=SAMPLE_ROWS,
            raise_if_empty=False,
            truncate_ragged_lines=True,
        )

    raw = read(False)
    header = bool(raw.columns) and _has_header(raw)
    if header:
        names = [str(v or "") for v in raw.row(0)]
        duplicated = sorted(n for n, c in Counter(n.casefold() for n in names).items() if c > 1)
        if duplicated:
            raise OnboardingError(f"colonnes en double dans l'en-tête : {duplicated}")
        frame = raw.slice(1)
        frame.columns = names
    else:
        warnings.append("pas d'en-tête détecté : colonnes nommées column_1, column_2...")
        frame = raw
        frame.columns = [f"column_{i + 1}" for i in range(frame.width)]

    types: dict[str, str] = {}
    for column, series in zip(infer_columns(frame, frame.columns), frame, strict=True):
        types[column.name] = _keep_text(series, column.type, warnings)
        if not column.non_empty:
            warnings.append(f"colonne {column.name!r} entièrement vide : lue en string")

    if engine == "polars":
        options: dict = {"has_header": header, "separator": separator}
    else:
        options = {"header": header, "delimiter": separator, "encoding": encoding}
        if header:
            options["enforceSchema"] = False  # l'en-tête de chaque fichier est vérifié
        values = [v for series in frame for v in series.drop_nulls()]
        # Toujours : RFC 4180, comme Polars. Le défaut de Spark (`\\`) fusionne deux colonnes
        # quand un champ entre guillemets finit par `\\`.
        options["escape"] = '"'
        if any("\n" in v or "\r" in v for v in values):
            options["multiLine"] = True
    return _Sample(frame, types, options, engine)


def _keep_text(series: pl.Series, inferred: str, warnings: list[str]) -> str:
    """`string` quand le type inféré se lirait en perdant des caractères."""
    values = series.filter(series != "").drop_nulls()
    if inferred in ("int", "long", "double") and values.str.contains(r"^[+-]?0\d").any():
        warnings.append(f"colonne {series.name!r} : zéros en tête, gardée en string")
        return "string"
    if inferred == "double" and values.str.contains(r"^[+-]?\d+$").all():
        warnings.append(f"colonne {series.name!r} : entiers trop grands pour long, en string")
        return "string"
    if inferred == "string" and len(values) and values.str.contains(r"^-?\d+,\d+$").all():
        warnings.append(f"colonne {series.name!r} : virgule décimale, lue en string")
    return inferred


def _typed_sample(path: Path, file_format: str, engine: str, warnings: list[str]) -> _Sample:
    if file_format == "parquet":
        frame = pl.read_parquet(path, n_rows=SAMPLE_ROWS)
    else:
        sheets = fastexcel.read_excel(path).sheet_names
        if len(sheets) > 1:
            warnings.append(
                f"{len(sheets)} feuilles : seule la première ({sheets[0]!r}) est lue "
                "(option sheet_name pour en choisir une autre)"
            )
        frame = pl.read_excel(path, read_options={"n_rows": SAMPLE_ROWS})
    names = {pl.String: "string", pl.Boolean: "boolean", pl.Date: "date"}
    types = {
        name: names.get(dtype, "double" if dtype.is_numeric() else "other")
        for name, dtype in frame.schema.items()
    }
    return _Sample(frame, types, {}, engine)


# -- propositions -------------------------------------------------------------


def _checks(sample: _Sample) -> tuple[list[tuple[dict, str]], list[dict]]:
    """(contrôles `warn` avec leur raison, bornes observées à laisser en commentaire)."""
    checks: list[tuple[dict, str]] = []
    ranges: list[dict] = []
    rows = sample.frame.height
    for series in sample.frame:
        name, kind = series.name, sample.types[series.name]
        filled = series.drop_nulls()
        if series.dtype == pl.String:
            filled = filled.filter(filled != "")
        complete = len(filled) == rows
        if complete:
            check = {"type": "not_null", "column": name, "severity": "warn"}
            checks.append((check, f"aucune valeur vide sur {rows} lignes"))
        lowered = name.lower()
        if complete and (lowered == "id" or lowered.endswith("_id")) and filled.n_unique() == rows:
            check = {"type": "unique", "columns": [name], "severity": "warn"}
            checks.append((check, f"{rows} valeurs toutes distinctes"))
        if kind == "string" and len(filled):
            values = sorted(filled.unique().to_list())
            # Répétées seulement : des valeurs toutes différentes (e-mails, noms) ne sont pas
            # des catégories, et seraient commitées.
            if (
                len(values) <= MAX_VALUES
                and len(values) * 2 <= len(filled)
                and all(len(v) <= MAX_VALUE_LENGTH and v.isprintable() for v in values)
            ):
                check = {
                    "type": "accepted_values",
                    "column": name,
                    "values": values,
                    "severity": "warn",
                }
                checks.append((check, f"{len(values)} valeur(s) distincte(s) observée(s)"))
        if kind in ("int", "long", "double") and len(filled):
            numbers = filled
            if series.dtype == pl.String:
                numbers = filled.str.strip_chars().cast(pl.Float64, strict=False)
                if kind != "double":
                    numbers = filled.cast(pl.Int64)
            numbers = numbers.drop_nans() if numbers.dtype.is_float() else numbers
            low, high = numbers.min(), numbers.max()
            if isinstance(low, Decimal):  # parquet : YAML ne sait pas écrire un Decimal
                low, high = float(low), float(high)
            if low is not None:
                ranges.append({"type": "range", "column": name, "min": low, "max": high})
    checks.append(({"type": "row_count", "min": 1, "severity": "warn"}, "fichier non vide"))
    return checks, ranges


def _pattern(path: Path) -> str:
    """Le nom du fichier, chiffres et dates remplacés par `*`."""
    literal = re.sub(r"([\[?*])", r"[\1]", path.stem.lower())
    stem = re.sub(r"\d+(?:[-_.:t]?\d+)*", "*", literal)
    if not re.search(r"[^\W\d_]", stem):
        raise OnboardingError(
            f"{path.name} : le motif {stem + path.suffix.lower()!r} prendrait presque tous les "
            "fichiers ; renommer l'exemple avec un préfixe (ex. ventes_2026-12-01.csv)"
        )
    return stem + path.suffix.lower()


# -- rendu --------------------------------------------------------------------


def _flow(value: object) -> str:
    return yaml.safe_dump(
        value, default_flow_style=True, sort_keys=False, allow_unicode=True, width=10**9
    ).strip()


def _block(value: dict, indent: int = 0) -> list[str]:
    text = yaml.safe_dump(
        value, default_flow_style=False, sort_keys=False, allow_unicode=True, width=10**9
    )
    return [" " * indent + line for line in text.rstrip("\n").split("\n")]


def _render(
    config: dict,
    path: Path,
    sample: _Sample,
    checks: list[tuple[dict, str]],
    ranges: list[dict],
) -> str:
    name = "".join(c for c in path.name if c.isprintable())
    lines = [
        f"# Proposé par `make onboard` depuis {name}, sur {sample.frame.height} ligne(s).",
        "# À relire avant de commiter. `schedule` (absent : lancement manuel) reste à choisir.",
        "source:",
        *_block(config["source"], 2),
        "reader:",
    ]
    lines += _block({"options": config["reader"]["options"]}, 2)
    if "columns_type" in config["reader"]:
        lines.append("  # Types inférés, dans l'ordre du fichier.")
        lines += _block({"columns_type": config["reader"]["columns_type"]}, 2)
    lines += _block({"storage": config["storage"]})
    lines += [
        "# Contrôles observés sur l'échantillon, en avertissement : passer en `error`",
        "# (ou `quarantine`) ceux qui sont de vraies règles.",
        "quality:",
        "  checks:",
    ]
    for check, reason in checks:
        lines += [f"    # {reason}", f"    - {_flow(check)}"]
    if ranges:
        lines.append("    # Bornes observées, à activer si ce sont des règles :")
        lines += [f"    # - {_flow(check | {'severity': 'warn'})}" for check in ranges]
    lines += _block({"schema_drift": config["schema_drift"]})
    lines += [
        "# Écarter les lignes non conformes au lieu de les perdre (quarantine/<table>) :",
        "# quarantine:",
        "#   max_ratio: 0.05",
    ]
    return "\n".join(lines) + "\n"


# -- collisions ---------------------------------------------------------------


def _overlap(first: str, second: str) -> bool:
    """Vrai si un même nom peut correspondre aux deux motifs fnmatch. Un `[...]`
    est traité comme `?` : au pire un refus de trop."""
    a, b = (re.sub(r"\[[^\]]+\]", "?", p.lower()) for p in (first, second))

    @cache
    def meet(i: int, j: int) -> bool:
        if i == len(a) and j == len(b):
            return True
        if i < len(a) and a[i] == "*":
            return meet(i + 1, j) or (j < len(b) and meet(i, j + 1))
        if j < len(b) and b[j] == "*":
            return meet(i, j + 1) or (i < len(a) and meet(i + 1, j))
        if i == len(a) or j == len(b):
            return False
        return (a[i] == b[j] or "?" in (a[i], b[j])) and meet(i + 1, j + 1)

    return meet(0, 0)


def check_collisions(config: dict, config_root: Path, output: Path) -> list[str]:
    """Refuse un nom pris, des motifs qui recouvrent ceux d'une autre source ou des
    tables du lake imbriquées. `output` (réécrit avec FORCE) est ignoré.
    Retourne les points à vérifier."""
    registry, invalid = SourceRegistry.load_valid(config_root)
    output = output.resolve()
    others = [c for c in registry.sources + registry.defaults if c.path.resolve() != output]
    new = LoadedConfig(_validate(config), output)
    for other in others:
        if other.name == new.name:
            raise OnboardingError(
                f"nom {new.name!r} déjà pris par {other.path} : choisir un autre NAME"
            )
    for other in others:
        if other not in registry.sources:
            continue
        for mine in new.config.source.patterns:
            for theirs in other.config.source.patterns:
                if _overlap(mine, theirs):
                    raise OnboardingError(
                        f"motif {mine!r} recouvre {theirs!r} de {other.name!r} ({other.path}) : "
                        "renommer le fichier exemple ou restreindre l'autre motif"
                    )
    before = set(lake_target_conflicts(others))
    conflicts = [p for p in lake_target_conflicts([*others, new]) if p not in before]
    if conflicts:
        raise OnboardingError("\n".join(conflicts) + "\nChoisir un autre NAME.")
    warnings = [
        f"la table {new.config.table!r} est aussi écrite par {o.name!r} : leurs données se mêlent"
        for o in others
        if o.config.storage is not None and o.config.table.casefold() == new.config.table.casefold()
    ]
    warnings += [
        f"{path} est invalide : ses motifs n'ont pas pu être comparés"
        for path in invalid
        if path.resolve() != output
    ]
    return warnings
