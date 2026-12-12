from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StringType

from pipeline.config import SourceConfig
from pipeline.config.quality import QUARANTINE_REASONS_COLUMN, QUARANTINE_SOURCE_COLUMN
from pipeline.engine.spark.quarantine import CORRUPT_COLUMN, quoted, reasons_and_source
from pipeline.engine.spark.types import build_schema


class CSVReader:
    """Lit csv/txt : `reader.options` est passé tel quel à Spark (liste
    blanche validée au chargement), `reader.columns_type` donne le schéma
    explicite. Aucun défaut caché : une option absente du YAML prend le
    défaut de Spark (ex. `header=false`)."""

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def read(self, file_path: str, config: SourceConfig) -> DataFrame:
        df_reader = self.spark.read.options(**config.reader.options)
        schema = build_schema(config.reader.columns_type)
        if schema is not None:
            df_reader = df_reader.schema(schema)
        return df_reader.csv(file_path)

    def read_flagged(self, file_path: str, config: SourceConfig) -> DataFrame:
        """Comme `read`, avec `quarantine_reasons` et `quarantine_source` (P5-13,
        `pipeline/engine/spark/quarantine.py`) : les valeurs non vides que Spark n'a pas
        pu convertir. Les valeurs typées sont celles de `read`. Exige `columns_type`."""
        columns_type = config.reader.columns_type
        options = {
            key: value
            for key, value in config.reader.options.items()
            if key.lower() not in ("mode", "columnnameofcorruptrecord")
        }
        schema = build_schema(columns_type).add(CORRUPT_COLUMN, StringType(), True)
        frame = (
            self.spark.read.options(
                **options, mode="PERMISSIVE", columnNameOfCorruptRecord=CORRUPT_COLUMN
            )
            .schema(schema)
            .csv(file_path)
        )
        reasons, source = reasons_and_source(frame, columns_type, config.reader.options)
        return frame.select(
            *[quoted(name) for name in columns_type],
            reasons.alias(QUARANTINE_REASONS_COLUMN),
            source.alias(QUARANTINE_SOURCE_COLUMN),
        )
