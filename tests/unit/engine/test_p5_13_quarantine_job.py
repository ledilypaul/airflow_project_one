"""P5-13 : le job avec une quarantaine, par moteur (Spark et Polars) : une relance
réécrit exactement la partition de quarantaine, une source sans section n'y touche
pas, un contrôle `quarantine` qui ne peut pas s'exécuter bloque, une écriture en
échec ne laisse rien derrière elle."""

from pathlib import Path
from unittest.mock import MagicMock

import pyarrow.parquet as pq
import pytest
import yaml

from pipeline.config import SourceConfig
from pipeline.engine.polars.engine import PolarsEngine
from pipeline.engine.polars.writer import PolarsLakeWriter
from pipeline.engine.spark.engine import SparkEngine
from pipeline.jobs import ingest, polars_job, read_files_job
from pipeline.quality.results import QualityChecksFailed
from tests.unit.engine.test_p5_7_engine_golden import _final, _polars_config, _run

RUN_ID = "manual__2026-12-12T10:00:00+00:00"
STORAGE = {"format": "parquet", "mode": "overwrite", "raw_path": "raw/", "staging_path": "staging/"}
COLUMNS = {"id": "int", "amount": "double"}


def _source(name: str, *, quarantine=True, checks=None, columns=COLUMNS) -> dict:
    raw = {
        "source": {"name": name, "format": "csv", "patterns": [f"{name}_*.csv"]},
        "reader": {"options": {"header": True, "enforceSchema": False}},
        "storage": dict(STORAGE),
    }
    if columns is not None:
        raw["reader"]["columns_type"] = columns
    if quarantine:
        raw["quarantine"] = {"max_ratio": 0.5}
    if checks:
        raw["quality"] = {"checks": checks}
    return raw


class Harness:
    """Les deux jobs sur un même jeu de sources, un lake par moteur."""

    def __init__(self, base: Path, spark_utc, monkeypatch, sources: dict[str, dict]):
        self.base, self.spark_utc, self.monkeypatch = base, spark_utc, monkeypatch
        for engine in ("spark", "polars"):
            folder = base / engine / "config" / "sources"
            folder.mkdir(parents=True)
            for name, raw in sources.items():
                data = raw if engine == "spark" else _polars_config(raw)
                (folder / f"{name}.yaml").write_text(yaml.safe_dump(data, sort_keys=False))
        (base / "data").mkdir()
        monkeypatch.setattr(read_files_job, "start_parent_watchdog", lambda: None)
        monkeypatch.setattr(read_files_job, "get_spark_session", lambda name: spark_utc)
        monkeypatch.setattr(SparkEngine, "close", lambda self: None)

    def run(self, files: dict[str, str]) -> dict[str, tuple]:
        """Écrit les fichiers et lance les deux jobs ; {moteur: (code, statuts)}."""
        rows = []
        for index, (name, text) in enumerate(files.items(), 1):
            path = self.base / "data" / name
            path.write_text(text)
            rows.append({"id": index, "file_path": str(path)})
        out = {}
        for engine, job in (("spark", read_files_job), ("polars", polars_job)):
            code, calls = _run(job, self.monkeypatch, self.base, engine, rows)
            out[engine] = (code, _final(calls))
        return out

    def table(self, engine: str, zone: str, name: str) -> list[dict]:
        lake = self.base / engine / "lake"
        files = [f for f in lake.rglob("*.parquet") if f"{zone}/{name}/" in str(f)]
        rows = [row for f in sorted(files) for row in pq.read_table(f).to_pylist()]
        for row in rows:
            row.pop("lake_ingested_at", None)
        return rows

    def files(self, engine: str, zone: str, name: str) -> list[str]:
        lake = self.base / engine / "lake" / zone / name
        return (
            sorted(str(p.relative_to(lake)) for p in lake.rglob("*.parquet"))
            if lake.exists()
            else []
        )


@pytest.fixture
def harness(tmp_path, spark_utc, monkeypatch):
    def make(sources):
        return Harness(tmp_path, spark_utc, monkeypatch, sources)

    return make


BAD = "id,amount\n1,1.5\n2,x\n3,3.5\n4,4.5\n"
GOOD = "id,amount\n1,1.5\n2,2.5\n3,3.5\n4,4.5\n"


def test_p5_13_a_rerun_rewrites_exactly_the_quarantine_partition(harness):
    job = harness({"qa": _source("qa")})
    for _ in range(2):
        outcome = job.run({"qa_1.csv": BAD})
        assert {code for code, _ in outcome.values()} == {0}
    for engine in ("spark", "polars"):
        rows = job.table(engine, "quarantine", "qa")
        assert [(r["id"], r["amount"], r["quarantine_reasons"]) for r in rows] == [
            ("2", "x", ["conversion: amount='x' vers double"])
        ]
        assert len(job.files(engine, "quarantine", "qa")) == 1  # une partition, pas deux écritures
        assert len(job.table(engine, "staging", "qa")) == 3
    # Le même fichier, le même run : les deux moteurs ont écrit la même chose.
    assert job.table("spark", "quarantine", "qa") == job.table("polars", "quarantine", "qa")


def test_p5_13_a_file_fixed_and_rerun_leaves_no_stale_quarantine(harness):
    job = harness({"qa": _source("qa")})
    job.run({"qa_1.csv": BAD})
    outcome = job.run({"qa_1.csv": GOOD})
    assert {code for code, _ in outcome.values()} == {0}
    for engine in ("spark", "polars"):
        assert job.table(engine, "quarantine", "qa") == []
        assert job.files(engine, "quarantine", "qa") == []
        assert len(job.table(engine, "staging", "qa")) == 4


def test_p5_13_a_file_rejected_on_rerun_leaves_no_stale_quarantine(harness):
    """Sous le seuil, puis au-dessus : rien de la tentative précédente ne reste."""
    job = harness({"qa": _source("qa")})
    job.run({"qa_1.csv": BAD})
    outcome = job.run({"qa_1.csv": "id,amount\nx,1\ny,2\n3,3\n"})  # 2 lignes sur 3 > 0,5
    assert {code for code, _ in outcome.values()} == {6}
    for engine in ("spark", "polars"):
        assert job.files(engine, "quarantine", "qa") == []
        assert job.files(engine, "staging", "qa") == []


def test_p5_13_section_removed_rerun_leaves_no_stale_quarantine(harness):
    job = harness({"qa": _source("qa")})
    job.run({"qa_1.csv": BAD})
    for engine in ("spark", "polars"):
        path = job.base / engine / "config" / "sources" / "qa.yaml"
        raw = yaml.safe_load(path.read_text())
        del raw["quarantine"]
        path.write_text(yaml.safe_dump(raw, sort_keys=False))
    outcome = job.run({"qa_1.csv": BAD})
    assert {code for code, _ in outcome.values()} == {0}
    for engine in ("spark", "polars"):
        assert job.files(engine, "quarantine", "qa") == []
        assert len(job.table(engine, "staging", "qa")) == 4


def test_p5_13_doubles_set_aside_by_a_check_read_alike(harness):
    checks = [{"type": "range", "column": "amount", "max": -1, "severity": "quarantine"}]
    source = _source("qa", checks=checks)
    source["quarantine"] = {"max_ratio": 1}
    job = harness({"qa": source})
    amounts = ["-0.0001", "0.0", "0.001", "12.5", "1234567.5", "10000000", "1.5e300"]
    rows = "".join(f"{i},{a}\n" for i, a in enumerate(amounts))
    outcome = job.run({"qa_1.csv": "id,amount\n" + rows + "9,-12345678\n"})
    assert {code for code, _ in outcome.values()} == {0}
    written = {
        engine: sorted(r["amount"] for r in job.table(engine, "quarantine", "qa"))
        for engine in ("spark", "polars")
    }
    assert written["polars"] == written["spark"]
    assert {"-1.0E-4", "1.0E7", "1.5E300"} <= set(written["spark"])


def test_p5_13_without_a_section_nothing_changes(harness):
    job = harness({"qn": _source("qn", quarantine=False)})
    outcome = job.run({"qn_1.csv": BAD})
    assert {code for code, _ in outcome.values()} == {0}
    for engine in ("spark", "polars"):
        assert not (job.base / engine / "lake" / "quarantine").exists()
        # La valeur non convertible reste nulle, comme avant : 4 lignes, une valeur nulle.
        assert sorted((r["id"], r["amount"]) for r in job.table(engine, "staging", "qn")) == [
            (1, 1.5),
            (2, None),
            (3, 3.5),
            (4, 4.5),
        ]


def test_p5_13_a_quarantine_check_that_cannot_run_blocks_the_file(harness):
    """Une colonne absente : le contrôle ne peut pas s'exécuter, ses lignes ne pourraient
    pas être écartées. Le fichier échoue (code 1 : la cause n'est pas jugée déterministe)."""
    checks = [{"type": "not_null", "column": "nope", "severity": "quarantine"}]
    job = harness({"qa": _source("qa", checks=checks, columns=None)})
    outcome = job.run({"qa_1.csv": GOOD})
    for engine, (code, statuses) in outcome.items():
        assert code == 1, engine
        ((status, message),) = statuses.values()
        assert status == "failed"
        assert message.startswith(
            "quality checks failed: not_null(nope): check error: column 'nope'"
        )
        assert job.files(engine, "quarantine", "qa") == []
        assert job.files(engine, "staging", "qa") == []
        assert len(job.table(engine, "raw", "qa")) == 4
    assert outcome["spark"] == outcome["polars"]


def test_p5_13_a_failing_staging_write_removes_results_and_quarantine(tmp_path, monkeypatch):
    lake = tmp_path / "lake"
    config = SourceConfig.model_validate(_polars_config(_source("qa")))
    csv = tmp_path / "qa_1.csv"
    csv.write_text(BAD)
    engine = PolarsEngine(None, PolarsLakeWriter(str(lake)))
    real = engine.write_lake

    def failing(frame, target, **kwargs):
        if target.startswith("staging"):
            raise OSError("disk full")
        return real(frame, target, **kwargs)

    monkeypatch.setattr(engine, "write_lake", failing)
    content = engine.read(str(csv), config, flag_conversions=True)
    with pytest.raises(OSError, match="disk full"):
        ingest.write_to_lake(
            engine, content, config, run_id=RUN_ID, source_file="qa_1.csv", file_id=1
        )
    assert list(lake.rglob("quarantine/**/*.parquet")) == []
    assert list(lake.rglob("quality/**/*.parquet")) == []
    assert list(lake.rglob("raw/**/*.parquet"))  # raw : la trace du fichier reçu


def test_p5_13_a_blocking_drift_removes_the_quarantine_partition():
    config = SourceConfig.model_validate({**_source("qa")})
    engine = MagicMock()
    notes: list[str] = []
    ingest._record_drift_failure(
        engine,
        config,
        {"run_id": RUN_ID, "source_file": "f.csv", "file_id": 1, "mode": "overwrite"},
        [],
        notes,
    )
    removed = [c.args[0] for c in engine.delete_partition.call_args_list]
    assert removed == ["staging/qa", "quality/qa", "quarantine/qa"]
    assert not notes


def test_p5_13_a_write_failure_of_the_quarantine_table_fails_the_file(tmp_path, monkeypatch):
    lake = tmp_path / "lake"
    config = SourceConfig.model_validate(_polars_config(_source("qa")))
    csv = tmp_path / "qa_1.csv"
    csv.write_text(BAD)
    engine = PolarsEngine(None, PolarsLakeWriter(str(lake)))
    monkeypatch.setattr(
        engine, "write_quarantine", MagicMock(side_effect=OSError("quarantine unavailable"))
    )
    content = engine.read(str(csv), config, flag_conversions=True)
    with pytest.raises(OSError, match="quarantine unavailable"):
        ingest.write_to_lake(
            engine, content, config, run_id=RUN_ID, source_file="qa_1.csv", file_id=1
        )
    assert list(lake.rglob("staging/**/*.parquet")) == []  # pas de staging sans sa quarantaine
    assert list(lake.rglob("quality/**/*.parquet")) == []


def test_p5_13_the_threshold_failure_is_a_deterministic_quality_failure(tmp_path):
    lake = tmp_path / "lake"
    raw = _polars_config(_source("qa"))
    raw["quarantine"] = {"max_ratio": 0.1}
    config = SourceConfig.model_validate(raw)
    csv = tmp_path / "qa_1.csv"
    csv.write_text(BAD)
    engine = PolarsEngine(None, PolarsLakeWriter(str(lake)))
    content = engine.read(str(csv), config, flag_conversions=True)
    with pytest.raises(QualityChecksFailed) as exc_info:
        ingest.write_to_lake(
            engine, content, config, run_id=RUN_ID, source_file="qa_1.csv", file_id=1
        )
    assert exc_info.value.deterministic  # code 6, jamais rejoué
    assert str(exc_info.value).startswith("quality checks failed: quarantine: 1 of 4 rows (25.0%)")
