"""Résultats des contrôles qualité, sans moteur (P5-6) : statuts, exceptions
et schéma Arrow de `quality/<table>`. Les moteurs importent d'ici."""

import difflib
from collections.abc import Callable, Sequence
from dataclasses import dataclass

import pyarrow as pa

from pipeline.config.quality import QualityCheck, RowCountCheck, UniqueCheck

PASS = "pass"
FAIL = "fail"
WARN = "warn"
ERROR = "error"
# P5-13 : des lignes en échec d'un contrôle `severity: quarantine`, écartées dans
# quarantine/<table> ; le fichier, lui, continue (jamais bloquant).
QUARANTINE = "quarantine"

_MAX_MESSAGE = 500

# Une ligne par contrôle ; le writer y ajoute lake_run_id, lake_source_file,
# lake_file_id et lake_ingested_at.
RESULTS_SCHEMA = pa.schema(
    [
        pa.field("source_name", pa.string(), False),
        pa.field("check_name", pa.string(), False),
        pa.field("check_type", pa.string(), False),
        pa.field("check_columns", pa.list_(pa.field("element", pa.string(), False)), False),
        pa.field("severity", pa.string(), False),
        # pass | fail | warn | quarantine | error (voir pipeline/quality/checks.py).
        pa.field("status", pa.string(), False),
        # Lignes en échec ; null pour row_count et pour le statut error.
        pa.field("failed_rows", pa.int64(), True),
        # Lignes contrôlées (données du staging) ; null si le comptage a échoué.
        pa.field("checked_rows", pa.int64(), True),
        # Détail lisible ; null quand le contrôle passe ; `check error: ...` pour error.
        pa.field("message", pa.string(), True),
        # La règle appliquée (JSON), pour l'audit : la config peut changer d'un run à l'autre.
        pa.field("check_definition", pa.string(), False),
    ]
)


@dataclass(frozen=True)
class CheckResult:
    check: QualityCheck
    status: str
    failed_rows: int | None
    checked_rows: int | None
    message: str | None

    @property
    def name(self) -> str:
        return self.check.check_name

    @property
    def type(self) -> str:
        return self.check.type

    @property
    def columns(self) -> tuple[str, ...]:
        return self.check.check_columns

    @property
    def severity(self) -> str:
        return self.check.severity

    @property
    def blocking(self) -> bool:
        """Staging non écrit : sévérité `error` et statut `fail` ou `error`, ou
        contrôle `quarantine` qui n'a pas pu s'exécuter (statut `error`) : ses
        lignes ne pourraient pas être écartées, le staging les garderait en silence.
        Un contrôle `quarantine` en échec (statut `quarantine`) ne bloque pas."""
        if self.severity == "quarantine":
            return self.status == ERROR
        return self.severity == "error" and self.status in (FAIL, ERROR)


class QualityChecksFailed(Exception):
    """Au moins un contrôle bloquant : le staging n'est pas écrit.

    `notes` complète le résumé sans le remplacer (ex. `results not recorded:
    disk full` quand l'écriture des résultats échoue elle aussi)."""

    def __init__(self, results: Sequence[CheckResult], *, notes: Sequence[str] = ()):
        self.results = list(results)
        self.notes = list(notes)
        message = failure_summary(self.results)
        if self.notes:
            message += f" ({'; '.join(self.notes)})"
        super().__init__(message)

    @property
    def deterministic(self) -> bool:
        """Vrai quand une nouvelle tentative échouerait de la même façon
        (P2-6) : chaque contrôle bloquant a trouvé des lignes en échec
        (statut `fail`), et rien d'autre n'a échoué (aucune note : résultats
        enregistrés, partition staging précédente supprimée). Un contrôle
        bloquant qui n'a pas pu s'exécuter (statut `error`) ne l'est pas :
        sa cause peut être passagère (erreur Spark)."""
        failures = blocking_failures(self.results)
        return bool(failures) and not self.notes and all(r.status == FAIL for r in failures)


class QualityChecksError(Exception):
    """Le moteur lui-même a levé une exception (C-1) : aucun résultat, le
    staging n'est pas écrit (« fermé par défaut »). Message court."""


def blocking_failures(results: Sequence[CheckResult]) -> list[CheckResult]:
    return [r for r in results if r.blocking]


def failure_summary(results: Sequence[CheckResult]) -> str:
    """`quality checks failed: not_null(id): 3 rows; range(amount): 1 row`
    (contrôles bloquants seulement ; un contrôle `error` qui n'a pas pu
    s'exécuter y figure avec son message `check error: ...`)."""
    failures = "; ".join(f"{r.name}: {r.message}" for r in blocking_failures(results))
    return f"quality checks failed: {failures}"


def result_rows(results: Sequence[CheckResult], *, source_name: str) -> list[tuple]:
    """Les lignes de `RESULTS_SCHEMA`, une par contrôle."""
    return [
        (
            source_name,
            r.name,
            r.type,
            list(r.columns),
            r.severity,
            r.status,
            r.failed_rows,
            r.checked_rows,
            r.message,
            r.check.model_dump_json(exclude_none=True),
        )
        for r in results
    ]


def short_error(exc: BaseException) -> str:
    """Première ligne utile d'une exception (Spark/Py4J en font des pages)."""
    java_exception = getattr(exc, "java_exception", None)
    text = str(java_exception) if java_exception is not None else str(exc)
    first = next((line.strip() for line in text.splitlines() if line.strip()), type(exc).__name__)
    return first if len(first) <= _MAX_MESSAGE else first[: _MAX_MESSAGE - 3] + "..."


def as_text(value: bool | int | str) -> str:
    """Une valeur de `accepted_values`, comparée à la forme texte de la colonne."""
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def missing_column_error(name: str, columns: Sequence[str]) -> str:
    """Message d'un contrôle dont la colonne manque, avec la colonne la plus proche."""
    same_case = [c for c in columns if c.casefold() == name.casefold()]
    hint = same_case or difflib.get_close_matches(name, list(columns), n=1, cutoff=0.6)
    suggestion = f" (did you mean {hint[0]!r}?)" if hint else ""
    return f"check error: column {name!r} not found in the data{suggestion}"


def _rows(count: int) -> str:
    return f"{count} row" if count == 1 else f"{count} rows"


def check_result(
    check: QualityCheck, failed: int | None, total: int | None, error: str | None
) -> CheckResult:
    """Le résultat d'un contrôle, depuis ses comptes (communs aux moteurs)."""
    if error is not None:
        if not error.startswith("check error:"):
            error = f"check error: {error}"
        return CheckResult(check, ERROR, None, total, error)

    if isinstance(check, RowCountCheck):
        too_few = check.min is not None and total < check.min
        too_many = check.max is not None and total > check.max
        if not (too_few or too_many):
            return CheckResult(check, PASS, None, total, None)
        if check.min is not None and check.max is not None:
            expected = f"between {check.min} and {check.max}"
        elif check.min is not None:
            expected = f">= {check.min}"
        else:
            expected = f"<= {check.max}"
        message = f"{_rows(total)}, expected {expected}"
        return CheckResult(check, _failed_status(check), None, total, message)

    failed = int(failed)
    if failed == 0:
        return CheckResult(check, PASS, 0, total, None)
    return CheckResult(check, _failed_status(check), failed, total, _rows(failed))


def _failed_status(check: QualityCheck) -> str:
    return {"warn": WARN, "quarantine": QUARANTINE}.get(check.severity, FAIL)


def evaluate_checks(
    checks: Sequence[QualityCheck],
    *,
    condition: Callable[[QualityCheck], object],
    key: Callable[[str], object],
    aggregate: Callable[[dict, dict], tuple[int | None, dict[int, int]]],
    duplicated_rows: Callable[[list], int],
) -> list[CheckResult]:
    """Déroulé commun aux moteurs : `condition` (lignes en échec d'un contrôle
    par ligne) et `key` (colonne d'un `unique`) construisent les expressions du
    moteur ; `aggregate` compte les lignes et chaque condition en une passe ;
    `duplicated_rows` compte les lignes d'une clé partagée. Un contrôle qui ne
    peut pas s'exécuter échoue seul (statut `error`)."""
    checks = list(checks)
    errors: dict[int, str] = {}
    conditions: dict[int, object] = {}
    unique_keys: dict[int, list] = {}
    for index, check in enumerate(checks):
        try:
            if isinstance(check, UniqueCheck):
                unique_keys[index] = [key(name) for name in check.columns]
            elif not isinstance(check, RowCountCheck):
                conditions[index] = condition(check)
        except Exception as exc:  # noqa: BLE001 - C-1 : un contrôle n'arrête pas les autres
            errors[index] = short_error(exc)

    total, counts = aggregate(conditions, errors)
    if total is None:
        for index, check in enumerate(checks):
            if isinstance(check, RowCountCheck):
                errors.setdefault(index, errors.get(-1, "row count failed"))

    for index, keys in unique_keys.items():
        try:
            counts[index] = duplicated_rows(keys)
        except Exception as exc:  # noqa: BLE001 - un contrôle n'arrête pas les autres
            errors[index] = short_error(exc)

    return [
        check_result(check, counts.get(index), total, errors.get(index))
        for index, check in enumerate(checks)
    ]
