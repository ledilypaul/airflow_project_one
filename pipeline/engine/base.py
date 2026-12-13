"""Interface d'un moteur d'ingestion (P5-6). Aucun import de moteur ici."""

from collections.abc import Sequence
from typing import Any, Protocol

from pipeline.config import SourceConfig, SourceRegistry
from pipeline.config.quality import QualityCheck
from pipeline.quality.results import CheckResult
from pipeline.schema.drift import ReadPlan
from pipeline.schema.model import Schema

# Les données d'un fichier, dans le type propre au moteur.
Frame = Any


class Engine(Protocol):
    name: str  # "spark" | "polars"

    def config_problems(self, registry: SourceRegistry) -> list[str]:
        """Ce que seul le moteur peut refuser dans les configs (ex. regex)."""

    def get_config(self, path: str) -> SourceConfig: ...

    def observe_schema(self, path: str, config: SourceConfig) -> Schema | None:
        """Le schéma du fichier avant sa lecture (P5-9, `pipeline/schema/observe.py`,
        commun aux moteurs) ; None s'il n'y a rien à observer. Lève
        `NotObservable` pour un chemin non local."""

    def read(
        self,
        path: str,
        config: SourceConfig,
        plan: ReadPlan | None = None,
        *,
        flag_conversions: bool = False,
    ) -> Frame:
        """`plan` : lecture par nom d'un fichier dont la dérive est acceptée (P5-9).

        `flag_conversions` (P5-13, source avec une section `quarantine`) : le Frame porte
        en plus `quarantine_reasons` (liste de raisons, vide pour une ligne conforme) et
        `quarantine_source` (texte d'origine d'une ligne non convertible), qu'ignore
        tout sauf les méthodes de quarantaine ci-dessous. Une valeur est non convertible
        quand son texte est non vide et que le moteur la lit comme nulle."""

    def persist(self, frame: Frame) -> Frame:
        """Garde les données lues plusieurs fois ; `unpersist` les libère."""

    def unpersist(self, frame: Frame) -> None: ...

    def clean_for_staging(self, frame: Frame) -> Frame:
        """Retire les lignes entièrement vides et les doublons exacts."""

    def run_checks(self, frame: Frame, checks: Sequence[QualityCheck]) -> list[CheckResult]: ...

    # P5-13 : quarantaine des lignes non conformes (`pipeline/quality/quarantine.py`).

    def declared_columns(self, frame: Frame) -> Frame:
        """Le Frame lu avec `flag_conversions`, sans les colonnes de quarantaine :
        toutes les lignes, valeurs non convertibles à null (la zone raw)."""

    def split_unconvertible(self, frame: Frame) -> tuple[Frame, Frame]:
        """(lignes convertibles sans colonne de quarantaine, lignes écartées :
        les colonnes déclarées en texte puis `quarantine_reasons`)."""

    def split_failing(self, frame: Frame, checks: Sequence[QualityCheck]) -> tuple[Frame, Frame]:
        """(lignes gardées, lignes écartées, même forme) selon les contrôles de sévérité
        `quarantine`, avec le prédicat que `run_checks` compte."""

    def union(self, frames: Sequence[Frame]) -> Frame: ...

    def count(self, frame: Frame) -> int: ...

    def write_quarantine(
        self,
        frame: Frame,
        target: str,
        *,
        mode: str,
        run_id: str,
        source_file: str,
        file_id: int,
    ) -> int:
        """Écrit la partition (run, fichier) de `quarantine/<table>`."""

    def location(self, target: str) -> str: ...

    def write_lake(
        self,
        frame: Frame,
        target: str,
        *,
        mode: str,
        run_id: str,
        source_file: str,
        file_id: int,
    ) -> int:
        """Écrit la partition (run, fichier) de `target` ; lignes écrites."""

    def write_results(
        self, results: Sequence[CheckResult], target: str, *, source_name: str, **partition
    ) -> int:
        """Écrit les résultats qualité, mêmes arguments de partition."""

    def delete_partition(self, target: str, *, run_id: str, source_file: str) -> bool: ...

    def close(self) -> None: ...
