"""Comparaison d'un schéma observé au schéma attendu (P5-9). Pur : ni E/S, ni
moteur, ni Airflow.

`compare` détecte quatre cas, chacun avec l'action de la politique du YAML :

- `added` : colonne du fichier absente du schéma attendu ;
- `removed` : colonne attendue absente du fichier ;
- `reordered` : les colonnes communes ne sont pas dans l'ordre attendu ;
- `type_change` : aucune valeur non vide de l'échantillon ne se convertit dans
  le type attendu (D5 ; en dessous, ce n'est pas une dérive). Sans échantillon
  (parquet, xlsx), deux types différents.

Un renommage probable (une colonne retirée et une ajoutée aux noms proches,
`difflib` seuil 0,8) complète le message ; il ne déclenche aucune politique.
Les noms se comparent sans tenir compte de la casse, comme l'en-tête chez Spark.
"""

import difflib
import json
from dataclasses import dataclass

from pipeline.config import SourceConfig
from pipeline.config.models import SchemaDriftSection
from pipeline.config.quality import SchemaDriftCheck
from pipeline.config.types import TYPE_ALIASES
from pipeline.quality.results import FAIL, WARN, CheckResult
from pipeline.schema.model import Column, Schema

RENAME_THRESHOLD = 0.8
_LABELS = {"type_change": "type incompatible"}


@dataclass(frozen=True)
class Drift:
    kind: str  # added | removed | reordered | type_change
    columns: tuple[str, ...]
    detail: str
    action: str  # ignore | warn | fail


@dataclass(frozen=True)
class ReadPlan:
    """Comment lire un fichier dont la dérive est acceptée (D6, lecture par nom).

    `file_columns` : le schéma positionnel passé au reader CSV (`columns_type`),
    dans l'ordre du fichier, avec les types déclarés (`string` pour une colonne
    ajoutée) ; None quand le format se lit par nom. `select` : les colonnes
    écrites, dans l'ordre attendu (une colonne ajoutée n'y figure jamais).
    `missing` : colonnes déclarées absentes du fichier, remplies de null."""

    file_columns: tuple[tuple[str, str], ...] | None
    select: tuple[str, ...]
    missing: tuple[tuple[str, str], ...]

    def config_for_read(self, config: SourceConfig) -> SourceConfig:
        if self.file_columns is None:
            return config
        reader = config.reader.model_copy(update={"columns_type": dict(self.file_columns)})
        return config.model_copy(update={"reader": reader})


@dataclass(frozen=True)
class DriftReport:
    drifts: tuple[Drift, ...]
    renames: tuple[tuple[str, str], ...]  # (retirée, ajoutée)
    plan: ReadPlan | None
    written: Schema  # le schéma des colonnes écrites : la référence du fichier suivant

    @property
    def reported(self) -> list[Drift]:
        return [d for d in self.drifts if d.action != "ignore"]

    @property
    def blocking(self) -> list[Drift]:
        return [d for d in self.drifts if d.action == "fail"]

    @property
    def message(self) -> str:
        parts = [f"{_LABELS.get(d.kind, d.kind)} {d.detail}" for d in self.reported]
        text = "schema drift: " + "; ".join(parts)
        if self.renames and any(d.kind in ("added", "removed") for d in self.reported):
            text += " (probable rename: " + ", ".join(f"{a} -> {b}" for a, b in self.renames) + ")"
        return text


class SchemaDriftFailed(Exception):
    """Une dérive bloquante : le fichier est `failed`, rien n'est écrit pour lui.
    `notes` : ce qui a échoué en plus (résultats non enregistrés)."""

    def __init__(self, report: DriftReport, *, notes: list[str] | None = None):
        self.report = report
        self.notes = notes or []
        message = report.message
        if self.notes:
            message += f" ({'; '.join(self.notes)})"
        super().__init__(message)

    @property
    def deterministic(self) -> bool:
        """Vrai quand un nouvel essai échouerait pareil : la dérive ne dépend que
        du fichier et du YAML, sauf si l'enregistrement des résultats a échoué."""
        return not self.notes


def expected_from_columns_type(columns_type: dict[str, str]) -> Schema:
    return Schema(
        tuple(
            Column(name, TYPE_ALIASES.get(t.strip().lower(), t.strip().lower()))
            for name, t in columns_type.items()
        )
    )


def compare(
    expected: Schema, observed: Schema, policy: SchemaDriftSection, *, typed: bool
) -> DriftReport:
    """`typed` : `expected` vient de `reader.columns_type` (lecture positionnelle
    typée, colonnes absentes remplies de null) ; sinon d'un fichier précédent."""
    exp = {c.name.casefold(): c for c in expected.columns}
    obs = {c.name.casefold(): c for c in observed.columns}
    removed = [c.name for c in expected.columns if c.name.casefold() not in obs]
    added = [c.name for c in observed.columns if c.name.casefold() not in exp]
    common = [k for k in exp if k in obs]
    in_file_order = [k for k in obs if k in exp]

    found: list[Drift] = []
    if removed:
        found.append(Drift("removed", tuple(removed), f"[{', '.join(removed)}]", policy.on_removed))
    if added:
        found.append(Drift("added", tuple(added), f"[{', '.join(added)}]", policy.on_added))
    if common != in_file_order:
        names = tuple(obs[k].name for k in in_file_order)
        wanted = [exp[k].name for k in common]
        found.append(
            Drift(
                "reordered",
                names,
                f"[{', '.join(names)}] (expected [{', '.join(wanted)}])",
                policy.on_reordered,
            )
        )
    changed = [
        (obs[k].name, exp[k].type, obs[k].type) for k in common if _incompatible(exp[k], obs[k])
    ]
    if changed:
        detail = "; ".join(f"{n}: expected {e}, observed {o}" for n, e, o in changed)
        names = tuple(n for n, _, _ in changed)
        found.append(Drift("type_change", names, f"[{detail}]", policy.on_type_change))

    structural = any(d.kind != "type_change" for d in found)
    plan = _plan(expected, observed, exp, obs, typed) if structural else None
    written = Schema(tuple(c for c in observed.columns if c.name.casefold() in exp))
    return DriftReport(tuple(found), _renames(removed, added), plan, written)


def _incompatible(expected: Column, observed: Column) -> bool:
    if observed.convertible is None:  # pas d'échantillon : le type physique
        return expected.type != observed.type
    return observed.non_empty > 0 and expected.type not in observed.convertible


def _renames(removed: list[str], added: list[str]) -> tuple[tuple[str, str], ...]:
    pairs = sorted(
        (
            (difflib.SequenceMatcher(None, r.casefold(), a.casefold()).ratio(), r, a)
            for r in removed
            for a in added
        ),
        reverse=True,
    )
    taken_r: set[str] = set()
    taken_a: set[str] = set()
    found = []
    for ratio, r, a in pairs:
        if ratio >= RENAME_THRESHOLD and r not in taken_r and a not in taken_a:
            taken_r.add(r)
            taken_a.add(a)
            found.append((r, a))
    return tuple(found)


def _plan(expected: Schema, observed: Schema, exp: dict, obs: dict, typed: bool) -> ReadPlan:
    select: list[str] = []
    missing: list[tuple[str, str]] = []
    for column in expected.columns:
        seen = obs.get(column.name.casefold())
        if seen is not None:
            select.append(column.name if typed else seen.name)
        elif typed:
            select.append(column.name)
            missing.append((column.name, column.type))
    file_columns = None
    if typed:
        file_columns = tuple(
            (
                (exp[c.name.casefold()].name, exp[c.name.casefold()].type)
                if c.name.casefold() in exp
                else (c.name, "string")
            )
            for c in observed.columns
        )
    return ReadPlan(file_columns, tuple(select), tuple(missing))


def drift_results(report: DriftReport) -> list[CheckResult]:
    """Une ligne de `quality/<table>` par dérive signalée (JSON dans `message`)."""
    results = []
    for drift in report.reported:
        failing = drift.action == "fail"
        check = SchemaDriftCheck(
            kind=drift.kind,
            policy=drift.action,
            columns=list(drift.columns),
            severity="error" if failing else "warn",
        )
        detail = {"kind": drift.kind, "columns": list(drift.columns), "detail": drift.detail}
        if report.renames:
            detail["renames"] = [list(r) for r in report.renames]
        results.append(
            CheckResult(
                check,
                FAIL if failing else WARN,
                len(drift.columns),
                None,
                json.dumps(detail, ensure_ascii=False),
            )
        )
    return results
