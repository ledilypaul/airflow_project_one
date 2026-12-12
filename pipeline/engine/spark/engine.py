"""Moteur Spark (P5-6) : l'interface `Engine` sur le code Spark existant
(reader, processor, contrôles, writer), sans en changer les règles."""

from collections.abc import Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pipeline.config import SourceConfig, SourceRegistry
from pipeline.config.quality import QUARANTINE_COLUMNS, QUARANTINE_REASONS_COLUMN, QualityCheck
from pipeline.engine.spark import quarantine
from pipeline.engine.spark.types import get_spark_type
from pipeline.file_reader.base_reader import BaseFileReader
from pipeline.processor.base_processor import BaseProcessor
from pipeline.quality.checks import java_regex_problems, results_dataframe, run_quality_checks
from pipeline.quality.results import CheckResult
from pipeline.schema.drift import ReadPlan
from pipeline.schema.model import Schema
from pipeline.schema.observe import observe_file
from storage.parquet_lake_writer import ParquetLakeWriter


class SparkEngine:
    name = "spark"

    def __init__(
        self,
        spark: SparkSession,
        writer: ParquetLakeWriter,
        reader: BaseFileReader | None = None,
    ):
        self.spark = spark
        self.writer = writer
        self.reader = reader  # absent quand seules les écritures servent

    def config_problems(self, registry: SourceRegistry) -> list[str]:
        loaded = registry.sources + registry.defaults
        return java_regex_problems(self.spark, [(item.path, item.config) for item in loaded])

    def get_config(self, path: str) -> SourceConfig:
        return self.reader.get_config(path)

    def observe_schema(self, path: str, config: SourceConfig) -> Schema | None:
        return observe_file(path, config)

    def read(
        self,
        path: str,
        config: SourceConfig,
        plan: ReadPlan | None = None,
        *,
        flag_conversions: bool = False,
    ) -> DataFrame:
        flags = {"flag_conversions": True} if flag_conversions else {}  # else: the call as before
        if plan is None:
            frame = self.reader.read_file(path, config=config, **flags)
        else:
            missing = dict(plan.missing)
            frame = self.reader.read_file(path, config=plan.config_for_read(config), **flags)
            frame = frame.select(
                *(
                    F.lit(None).cast(get_spark_type(missing[name])).alias(name)
                    if name in missing
                    else quarantine.quoted(name)
                    for name in plan.select
                ),
                *(quarantine.quoted(c) for c in QUARANTINE_COLUMNS if c in frame.columns),
            )
        if flag_conversions and QUARANTINE_REASONS_COLUMN not in frame.columns:
            frame = quarantine.no_flags(frame)
        return frame

    def persist(self, frame: DataFrame) -> DataFrame:
        return frame.persist()

    def unpersist(self, frame: DataFrame) -> None:
        frame.unpersist()

    def clean_for_staging(self, frame: DataFrame) -> DataFrame:
        """Minimal, deterministic cleanup of the staging zone (P2-2): drop the
        rows whose columns are all null, then exact duplicates. Nothing else:
        business transformations belong to P2-4.

        Runs on the business columns only, before the writer adds the technical
        ones: `lake_run_id` and `lake_source_file` are never null, so a fully
        empty row would never be dropped once they are there.
        """
        return BaseProcessor(frame).remove_empty_rows().remove_duplicates().df

    def run_checks(self, frame: DataFrame, checks: Sequence[QualityCheck]) -> list[CheckResult]:
        return run_quality_checks(frame, checks)

    def declared_columns(self, frame: DataFrame) -> DataFrame:
        return quarantine.declared_columns(frame)

    def split_unconvertible(self, frame: DataFrame) -> tuple[DataFrame, DataFrame]:
        return quarantine.split_unconvertible(frame)

    def split_failing(
        self, frame: DataFrame, checks: Sequence[QualityCheck]
    ) -> tuple[DataFrame, DataFrame]:
        return quarantine.split_failing(frame, checks)

    def union(self, frames: Sequence[DataFrame]) -> DataFrame:
        return quarantine.union(frames)

    def count(self, frame: DataFrame) -> int:
        return quarantine.count(frame)

    def location(self, target: str) -> str:
        return self.writer.location(target)

    def write_lake(self, frame: DataFrame, target: str, **partition) -> int:
        return self.writer.write(frame, target, **partition)

    write_quarantine = write_lake

    def write_results(
        self, results: Sequence[CheckResult], target: str, *, source_name: str, **partition
    ) -> int:
        frame = results_dataframe(self.spark, results, source_name=source_name)
        return self.writer.write(frame, target, **partition)

    def delete_partition(self, target: str, *, run_id: str, source_file: str) -> bool:
        return self.writer.delete_partition(
            self.spark, target, run_id=run_id, source_file=source_file
        )

    def close(self) -> None:
        self.spark.stop()
