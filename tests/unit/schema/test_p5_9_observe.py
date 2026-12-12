"""P5-9: `observe_file` sur de vrais fichiers, pour une source de chaque moteur."""

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pipeline.config import SourceConfig
from pipeline.schema.observe import SAMPLE_ROWS, NotObservable, observe_file

STORAGE = {"format": "parquet", "mode": "overwrite", "raw_path": "raw/"}


def _config(fmt="csv", engine="polars", options=None, columns_type=None):
    reader = {"options": options or {}}
    if columns_type:
        reader["columns_type"] = columns_type
    return SourceConfig.model_validate(
        {
            "source": {"name": "s", "format": fmt, "patterns": [f"*.{fmt}"], "engine": engine},
            "reader": reader,
            "storage": STORAGE,
        }
    )


SPARK_CSV = {"header": True}
POLARS_CSV = {}
CASES = [("spark", SPARK_CSV), ("polars", POLARS_CSV)]


@pytest.mark.parametrize(("engine", "options"), CASES)
def test_p5_9_csv_types_are_inferred_from_the_sample(tmp_path, engine, options):
    file = tmp_path / "a.csv"
    file.write_text(
        "id,price,day,at,flag,label,empty\n"
        "1,1.5,2026-11-01,2026-11-01 10:00:00,true,x,\n"
        "2,2,2026-11-02,2026-11-02T10:00:00Z,false,,\n"
    )
    schema = observe_file(str(file), _config(engine=engine, options=options))
    assert {c.name: c.type for c in schema.columns} == {
        "id": "int",
        "price": "double",
        "day": "date",
        "at": "timestamp",
        "flag": "boolean",
        "label": "string",
        "empty": "string",
    }
    price = schema.columns[1]
    assert "double" in price.convertible  # "2" se convertit aussi en long : au moins une valeur
    assert price.non_empty == 2 and schema.columns[-1].non_empty == 0


@pytest.mark.parametrize(("engine", "options"), CASES)
def test_p5_9_only_the_first_rows_are_sampled(tmp_path, engine, options):
    file = tmp_path / "a.csv"
    rows = ["1"] * SAMPLE_ROWS + ["not a number"]
    file.write_text("n\n" + "\n".join(rows) + "\n")
    assert observe_file(str(file), _config(engine=engine, options=options)).columns[0].type == "int"


def test_p5_9_headerless_csv_names_follow_the_engine_and_the_declared_types(tmp_path):
    file = tmp_path / "a.csv"
    file.write_text("1,x,extra\n2,y,more\n")
    declared = {"id": "int", "label": "string"}
    spark = _config(engine="spark", options={"header": False}, columns_type=declared)
    assert observe_file(str(file), spark).names == ["id", "label", "_c2"]
    polars = _config(engine="polars", options={"has_header": False})
    assert observe_file(str(file), polars).names == ["column_1", "column_2", "column_3"]
    # sans en-tête, le défaut de Spark : la première ligne est une donnée
    assert observe_file(str(file), _config(engine="spark")).names == ["_c0", "_c1", "_c2"]


def test_p5_9_spark_options_are_translated_and_latin1_is_not_observable(tmp_path):
    file = tmp_path / "a.csv"
    file.write_text("a;b\n1;2\n")
    spark = _config(engine="spark", options={"header": True, "sep": ";"})
    assert observe_file(str(file), spark).names == ["a", "b"]
    latin = _config(engine="spark", options={"header": True, "encoding": "ISO-8859-1"})
    with pytest.raises(NotObservable):
        observe_file(str(file), latin)


def test_p5_9_empty_file_and_distributed_path_have_nothing_to_observe(tmp_path):
    empty = tmp_path / "empty.csv"
    empty.write_text("")
    assert observe_file(str(empty), _config()) is None
    for uri in ("hdfs://nn/a.csv", "s3://bucket/a.csv"):
        with pytest.raises(NotObservable):
            observe_file(uri, _config())


def test_p5_9_parquet_schema_has_no_sample(tmp_path):
    file = tmp_path / "a.parquet"
    pq.write_table(pa.table({"id": pa.array([1], pa.int64()), "s": ["x"], "tags": [["a"]]}), file)
    schema = observe_file(str(file), _config("parquet", engine="spark"))
    assert [(c.name, c.type, c.convertible) for c in schema.columns] == [
        ("id", "long", None),
        ("s", "string", None),
        ("tags", "list<element: string>", None),
    ]


@pytest.mark.parametrize("engine", ["spark", "polars"])
def test_p5_9_xlsx_types_come_from_the_workbook(tmp_path, engine):
    pytest.importorskip("openpyxl")
    file = tmp_path / "a.xlsx"
    pd.DataFrame({"col1": [1, 2], "col2": ["a", "b"]}).to_excel(file, index=False)
    schema = observe_file(str(file), _config("xlsx", engine=engine))
    assert [(c.name, c.type) for c in schema.columns] == [("col1", "long"), ("col2", "string")]
