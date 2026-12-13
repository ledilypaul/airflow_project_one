"""P5-13 : la table de quarantaine est déclarée en sortie du job, avec le même nom
pour les deux moteurs (`utils/lake_lineage.py`)."""

from pipeline.config import SourceConfig
from storage.parquet_lake_writer import ParquetLakeWriter
from utils import polars_task
from utils.lake_lineage import output_targets, spark_dataset

STORAGE = {"format": "parquet", "mode": "overwrite", "raw_path": "raw/", "staging_path": "staging/"}


def _config(**extra) -> SourceConfig:
    return SourceConfig.model_validate(
        {
            "source": {"name": "orders", "format": "csv", "patterns": ["o_*.csv"]},
            "reader": {"columns_type": {"id": "int"}},
            "storage": STORAGE,
            **extra,
        }
    )


def test_p5_13_output_targets_list_the_quarantine_table_only_with_the_section():
    assert output_targets(_config()) == ["raw/orders", "staging/orders"]
    assert output_targets(_config(quality={"checks": [{"type": "row_count", "min": 1}]})) == [
        "raw/orders",
        "staging/orders",
        "quality/orders",
    ]
    assert output_targets(_config(quarantine={})) == [
        "raw/orders",
        "staging/orders",
        "quality/orders",
        "quarantine/orders",
    ]


def test_p5_13_the_dag_gives_the_polars_task_the_quarantine_table(tmp_path, monkeypatch):
    import yaml

    from dags.source_pipelines import build_dags

    root = tmp_path / "config"
    (root / "sources").mkdir(parents=True)
    source = {
        "source": {"name": "q", "format": "csv", "patterns": ["q_*.csv"], "engine": "polars"},
        "reader": {"columns_type": {"id": "int"}},
        "storage": STORAGE,
        "quarantine": {},
    }
    (root / "sources" / "q.yaml").write_text(yaml.safe_dump(source))
    monkeypatch.setenv("PIPELINE_CONFIG_ROOT", str(root))
    dag = build_dags(root)["ingest__q"]
    task = dag.get_task(polars_task.POLARS_TASK_ID)
    closure = task.python_callable.__closure__
    declared = next(c.cell_contents for c in closure if isinstance(c.cell_contents, list))
    assert declared == ["raw/q", "staging/q", "quality/q", "quarantine/q"]


def test_p5_13_polars_and_spark_name_the_quarantine_table_alike(tmp_path):
    lake = str(tmp_path / "lake")
    spark_location = ParquetLakeWriter(f"file://{lake}").location("quarantine/orders")
    from storage.lake_layout import table_location

    polars_location = table_location(lake, "quarantine/orders")
    assert spark_dataset(polars_location) == spark_dataset(spark_location)
    assert spark_dataset(polars_location) == ("file", f"{lake}/quarantine/orders")
