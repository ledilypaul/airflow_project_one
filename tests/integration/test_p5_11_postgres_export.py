"""P5-11 : export du staging vers un vrai Postgres (l'image du compose, par Docker).
Sauté sans Docker, sauf `REQUIRE_POSTGRES=1`."""

import datetime as dt
import math
import os
import re
import shutil
import subprocess
import time
from pathlib import Path
from unittest.mock import MagicMock

import polars as pl
import pytest

from pipeline.config import SourceConfig
from pipeline.config.registry import ConfigError, load_source_config
from pipeline.engine.polars.writer import PolarsLakeWriter
from pipeline.export.postgres import ExportError, export_table, read_current_rows
from utils.functions_utils import current_processed_files

ROOT = Path(__file__).resolve().parents[2]
COLUMNS = {
    "id": "int",
    "label": "string",
    "amount": "double",
    "big": "long",
    "ok": "boolean",
    "day": "date",
    "at": "timestamp",
}
SOURCE = {
    "source": {"name": "orders", "format": "csv", "patterns": ["o_*.csv"]},
    "reader": {"columns_type": COLUMNS},
    "storage": {
        "format": "parquet",
        "mode": "overwrite",
        "raw_path": "raw/",
        "staging_path": "staging/",
    },
}


def _spec(**values):
    export = {"type": "postgres", "connection_id": "wh", "table": "orders", **values}
    return SourceConfig.model_validate({**SOURCE, "exports": [export]}).exports[0]


@pytest.fixture(scope="module")
def postgres():
    import psycopg

    required = os.environ.get("REQUIRE_POSTGRES") == "1"
    if shutil.which("docker") is None:
        pytest.fail("docker required") if required else pytest.skip("no docker")
    image = re.search(r"image: (postgres:17\S+)", (ROOT / "docker-compose.yaml").read_text())[1]
    run = ["docker", "run", "-d", "--rm", "-p", "127.0.0.1::5432"]
    run += ["-e", "POSTGRES_PASSWORD=test", image]
    started = subprocess.run(run, capture_output=True, text=True, timeout=300)
    if started.returncode != 0:
        pytest.fail(started.stderr) if required else pytest.skip("docker unavailable")
    container = started.stdout.strip()
    try:
        port = (
            subprocess.check_output(["docker", "port", container, "5432"], text=True, timeout=30)
            .split(":")[-1]
            .strip()
        )
        dsn = f"host=127.0.0.1 port={port} user=postgres password=test dbname=postgres"
        for _ in range(60):
            try:
                psycopg.connect(dsn, connect_timeout=2).close()
                break
            except psycopg.OperationalError:
                time.sleep(1)
        yield dsn
    finally:
        subprocess.run(["docker", "stop", container], capture_output=True, timeout=60)


@pytest.fixture
def conn(postgres):
    import psycopg

    with psycopg.connect(postgres) as connection:
        connection.execute("DROP TABLE IF EXISTS orders")
        connection.commit()
        yield connection


def _write(lake, name, run_id, file_id, ids, label="a"):
    frame = pl.DataFrame(
        {
            "id": ids,
            "label": [label] * len(ids),
            "amount": [float("nan")] * len(ids),
            "big": [3_000_000_000] * len(ids),
            "ok": [True] * len(ids),
            "day": [dt.date(2026, 12, 1)] * len(ids),
            "at": [dt.datetime(2026, 12, 1, 10, 0, 0, 5)] * len(ids),
        },
        schema={
            "id": pl.Int32,
            "label": pl.String,
            "amount": pl.Float64,
            "big": pl.Int64,
            "ok": pl.Boolean,
            "day": pl.Date,
            "at": pl.Datetime("us"),
        },
    )
    PolarsLakeWriter(str(lake)).write(
        frame, "staging/orders", run_id=run_id, source_file=name, file_id=file_id
    )


def _export(conn, lake, files, spec):
    rows = read_current_rows(str(lake), "staging/orders", list(COLUMNS), files)
    export_table(conn, spec, COLUMNS, [f[0] for f in files], rows)


def _table(conn):
    return conn.execute(
        "SELECT id, label, lake_source_file, lake_file_id FROM orders ORDER BY id, lake_file_id"
    ).fetchall()


def test_p5_11_snapshot_replaces_the_rows_of_a_file(conn, tmp_path):
    _write(tmp_path, "o_1.csv", "run 1", 1, [1, 2])
    _write(tmp_path, "o_2.csv", "run 1", 2, [3])
    files = [("o_1.csv", 1, "run 1"), ("o_2.csv", 2, "run 1")]
    for _ in range(2):
        _export(conn, tmp_path, files, _spec())
    assert [r[0] for r in _table(conn)] == [1, 2, 3]
    value = conn.execute("SELECT amount, big, day, at FROM orders WHERE id = 1").fetchone()
    assert math.isnan(value[0]) and value[1:] == (
        3_000_000_000,
        dt.date(2026, 12, 1),
        dt.datetime(2026, 12, 1, 10, 0, 0, 5),
    )
    _write(tmp_path, "o_1.csv", "run 2", 3, [9])
    _export(conn, tmp_path, [("o_1.csv", 3, "run 2")], _spec())
    assert [(r[0], r[2]) for r in _table(conn)] == [(3, "o_2.csv"), (9, "o_1.csv")]
    # Traité sans ligne (tout en quarantaine) : la partition manque, les lignes partent.
    _export(conn, tmp_path, [("o_1.csv", 4, "run 3")], _spec())
    assert [r[0] for r in _table(conn)] == [3]


def test_p5_11_upsert_keeps_the_latest_and_never_goes_back(conn, tmp_path):
    spec = _spec(mode="upsert", keys=["id"])
    _write(tmp_path, "o_1.csv", "r1", 1, [1, 2], "old")
    _write(tmp_path, "o_2.csv", "r2", 2, [2, 3], "new")
    both = [("o_1.csv", 1, "r1"), ("o_2.csv", 2, "r2")]
    _export(conn, tmp_path, both, spec)
    _export(conn, tmp_path, both[:1], spec)  # l'ancien fichier rejoué
    assert [r[:2] for r in _table(conn)] == [(1, "old"), (2, "new"), (3, "new")]


@pytest.mark.parametrize(("ids", "message"), [([1, 1], "en double"), ([None], "sans valeur")])
def test_p5_11_upsert_refuses_ambiguous_keys(conn, tmp_path, ids, message):
    _write(tmp_path, "o_1.csv", "r1", 1, ids)
    with pytest.raises(ExportError, match=message):
        _export(conn, tmp_path, [("o_1.csv", 1, "r1")], _spec(mode="upsert", keys=["id"]))


def test_p5_11_another_table_shape_is_refused_and_nothing_is_written(conn, tmp_path):
    conn.execute("CREATE TABLE orders (id integer, lake_source_file text)")
    conn.commit()
    _write(tmp_path, "o_1.csv", "r1", 1, [1])
    with pytest.raises(ExportError, match="autres colonnes"):
        _export(conn, tmp_path, [("o_1.csv", 1, "r1")], _spec())
    assert conn.execute("SELECT count(*) FROM orders").fetchone()[0] == 0


def test_p5_11_a_missing_staging_table_is_an_error_not_an_empty_export(tmp_path):
    with pytest.raises(ExportError, match="LAKE_ROOT"):
        read_current_rows(str(tmp_path), "staging/orders", ["id"], [("o_1.csv", 1, "r1")])


def test_p5_11_current_files_are_the_latest_processed_listing():
    from sqlalchemy import create_engine, text

    engine = create_engine("sqlite://")
    with engine.begin() as db:
        db.execute(
            text(
                "CREATE TABLE file_list (id INTEGER, file_name TEXT, dag_run_id TEXT, "
                "status TEXT, source_name TEXT)"
            )
        )
        rows = [(1, "a", "r1", "processed"), (2, "b", "r1", "failed"), (3, "a", "r2", "processed")]
        rows += [(4, "a", "r3", "failed")]
        for row in rows:
            db.execute(
                text("INSERT INTO file_list VALUES (:i, :n, :r, :s, 'orders')"),
                dict(zip("inrs", row, strict=True)),
            )
    assert current_processed_files("r1", "orders", engine) == [("a", 3, "r2")]


@pytest.mark.parametrize(
    ("export", "extra", "message"),
    [
        ({"mode": "upsert"}, {}, "exige `keys`"),
        ({"keys": ["id"]}, {}, "ne sert qu"),
        ({"mode": "upsert", "keys": ["nope"]}, {}, "absentes"),
        ({"table": "orders; drop"}, {}, "exports.0.table"),
        ({}, {"reader": {}}, "columns_type"),
    ],
)
def test_p5_11_config_refusals(tmp_path, export, extra, message):
    import yaml

    raw = {**SOURCE, **extra}
    raw["exports"] = [{"type": "postgres", "connection_id": "wh", "table": "orders", **export}]
    path = tmp_path / "s.yaml"
    path.write_text(yaml.safe_dump(raw))
    with pytest.raises(ConfigError, match=re.escape(message)):
        load_source_config(path)


def test_p5_11_only_a_source_with_exports_gets_the_task(tmp_path):
    import yaml

    from dags.source_pipelines import build_dags

    (tmp_path / "sources").mkdir()
    for name, exports in (("with_x", [_spec().model_dump()]), ("without", [])):
        raw = {**SOURCE, "exports": exports}
        raw["source"] = {"name": name, "format": "csv", "patterns": [f"{name}_*.csv"]}
        (tmp_path / "sources" / f"{name}.yaml").write_text(yaml.safe_dump(raw))
    dags = build_dags(tmp_path)
    assert "export_postgres" in dags["ingest__with_x"].task_ids
    assert "export_postgres" not in dags["ingest__without"].task_ids


def test_p5_11_the_task_skips_without_a_processed_file(monkeypatch):
    from airflow.sdk.exceptions import AirflowSkipException

    from utils import export_task, functions_utils

    monkeypatch.setattr(functions_utils, "current_processed_files", lambda *a: [])
    with pytest.raises(AirflowSkipException):
        export_task.run_exports(MagicMock(), "r1")
