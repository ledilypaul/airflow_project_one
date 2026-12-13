"""P5-13 : repérage des valeurs non convertibles, par moteur et entre moteurs.

Spark. `columnNameOfCorruptRecord` n'est qu'un filtre (voir
`pipeline/engine/spark/quarantine.py`) : ces tests tiennent la garantie que le
critère donne, une ligne que Spark lit sans erreur n'est jamais écartée, quelles
que soient les options de conversion, et que le résultat ne dépend pas de la
requête posée ensuite (élagage de colonnes, filtres poussés dans le parseur).

Entre moteurs. Chaque valeur du corpus de `test_p5_7_polars_reader.py` donne les
mêmes raisons chez Spark et chez Polars.
"""

import pytest
from pyspark.sql import functions as F

from pipeline.config import SourceConfig
from pipeline.config.quality import QUARANTINE_REASONS_COLUMN, QUARANTINE_SOURCE_COLUMN
from pipeline.engine.polars.reader import read_file
from pipeline.file_reader.csv_reader import CSVReader
from pipeline.quality.quarantine import TEXT_LIMIT, conversion_reason
from tests.unit.engine.test_p5_7_polars_reader import VALUES

STORAGE = {"format": "parquet", "mode": "overwrite", "raw_path": "raw/", "staging_path": "staging/"}


def _config(engine: str, options: dict, columns_type: dict) -> SourceConfig:
    return SourceConfig.model_validate(
        {
            "source": {"name": "t", "format": "csv", "patterns": ["*"], "engine": engine},
            "reader": {"options": options, "columns_type": columns_type},
            "storage": STORAGE,
            "quarantine": {},
        }
    )


def _spark_flagged(spark, path, options, columns_type):
    config = _config("spark", options, columns_type)
    return CSVReader(spark).read_flagged(str(path), config), config


def _reasons(frame, key="id"):
    rows = frame.select(key, QUARANTINE_REASONS_COLUMN).collect()
    return {row[key]: list(row[QUARANTINE_REASONS_COLUMN]) for row in rows}


# ---------------------------------------------------------------------------
# Spark : jamais à tort
# ---------------------------------------------------------------------------

TYPED = {"id": "int", "amount": "double", "ok": "boolean", "day": "date", "at": "timestamp"}


def test_p5_13_spark_flagged_values_are_the_plain_reads_values(spark_utc, tmp_path):
    """Lire pour la quarantaine ne change aucune valeur : ni raw ni staging ne changent."""
    path = tmp_path / "t.csv"
    path.write_text(
        "id,amount,ok,day,at\n"
        "1,1.5,true,2026-11-01,2026-11-01 10:00:00\n"
        "2,x,yes,2026-13-45,nope\n"
        "3, 12,true,2026-11-01\n"  # ligne courte et valeur à espace
        "4,1,true,2026-11-01,2026-11-01 10:00:00,extra\n"  # ligne longue
        '5,"1,5",TRUE,2026-1-5,2026-11-01T10:00:00Z\n'
        ",,,,\n"
    )
    options = {"header": True, "enforceSchema": False}
    flagged, config = _spark_flagged(spark_utc, path, options, TYPED)
    plain = CSVReader(spark_utc).read(str(path), config)
    declared = flagged.drop(QUARANTINE_REASONS_COLUMN, QUARANTINE_SOURCE_COLUMN)
    assert plain.exceptAll(declared).count() == 0
    assert declared.exceptAll(plain).count() == 0
    assert plain.count() == declared.count() == 6


def test_p5_13_spark_rows_read_without_error_are_never_quarantined(spark_utc, tmp_path):
    """Une ligne trop courte ou trop longue, une valeur nulle déclarée, du texte
    avec espaces : Spark les lit sans erreur (le filtre de Spark les marque, pas le critère)."""
    path = tmp_path / "t.csv"
    path.write_text(
        "id,amount,label\n"
        "1,10,a\n"
        "2,10\n"  # courte : label nul
        "3,10,a,extra\n"  # longue : l'excédent est ignoré
        "4,NA,  \n"  # `NA` est la valeur nulle déclarée
        '5,"",b\n'  # vide entre guillemets
        "6,,\n"
    )
    options = {"header": True, "enforceSchema": False, "nullValue": "NA"}
    flagged, _ = _spark_flagged(
        spark_utc, path, options, {"id": "int", "amount": "double", "label": "string"}
    )
    assert _reasons(flagged) == {i: [] for i in range(1, 7)}


@pytest.mark.parametrize(
    "options, good, bad",
    [
        # Les formats de date et d'horodatage de l'utilisateur : ce que Spark lit n'est pas écarté.
        ({"dateFormat": "dd/MM/yyyy"}, "01/11/2026", "pas une date"),
        ({"timestampFormat": "dd/MM/yyyy HH:mm"}, "01/11/2026 10:00", "pas une heure"),
        ({"nanValue": "N/A"}, "N/A", "abc"),
        ({"positiveInf": "plus", "negativeInf": "moins"}, "plus", "abc"),
    ],
)
def test_p5_13_spark_conversion_options_decide_what_is_unconvertible(
    spark_utc, tmp_path, options, good, bad
):
    column = (
        "day" if "dateFormat" in options else "at" if "timestampFormat" in options else "amount"
    )
    types = {"id": "int", column: TYPED[column]}
    path = tmp_path / "t.csv"
    path.write_text(f"id,{column}\n1,{good}\n2,{bad}\n3,\n")
    flagged, _ = _spark_flagged(spark_utc, path, {"header": True, **options}, types)
    reasons = _reasons(flagged)
    assert reasons[1] == []
    assert reasons[2] == [conversion_reason(column, bad, types[column])]
    assert reasons[3] == []


def test_p5_13_spark_without_enforce_schema_the_schema_is_applied_by_position(spark_utc, tmp_path):
    """Sans `enforceSchema: false`, Spark ignore les noms de l'en-tête : les colonnes déclarées
    gardent leur texte, par position."""
    path = tmp_path / "t.csv"
    path.write_text("a,b\n1,2.5\nx,y\n")
    flagged, _ = _spark_flagged(
        spark_utc, path, {"header": True}, {"id": "int", "amount": "double"}
    )
    assert _reasons(flagged) == {
        1: [],
        None: [
            "conversion: id='x' vers int",
            "conversion: amount='y' vers double",
        ],
    }
    assert (
        flagged.where(F.col(QUARANTINE_SOURCE_COLUMN).isNotNull())
        .select(F.col(QUARANTINE_SOURCE_COLUMN).getField("id"))
        .first()[0]
        == "x"
    )


def test_p5_13_spark_flags_do_not_depend_on_the_columns_queried(spark_utc, tmp_path):
    """Élagage de colonnes et filtres poussés dans le parseur CSV : le résultat est le même."""
    path = tmp_path / "t.csv"
    path.write_text(
        "id,amount,ok,day,at\n"
        + "".join(f"{i},1.5,true,2026-11-01,2026-11-01 10:00:00\n" for i in range(1, 50))
        + "50,x,true,2026-11-01,2026-11-01 10:00:00\n"
        + "51,1,maybe,2026-11-01,2026-11-01 10:00:00\n"
        + "52,1,true,2026-11-01,notatime\n"
    )
    flagged, _ = _spark_flagged(spark_utc, path, {"header": True, "enforceSchema": False}, TYPED)
    everything = _reasons(flagged)
    assert sum(bool(r) for r in everything.values()) == 3
    only_reasons = flagged.select(QUARANTINE_REASONS_COLUMN)
    assert only_reasons.where(F.size(QUARANTINE_REASONS_COLUMN) > 0).count() == 3
    assert flagged.where(F.col("id") > 49).where(F.size(QUARANTINE_REASONS_COLUMN) > 0).count() == 3
    assert flagged.where(F.col("amount").isNull()).count() == 1
    assert flagged.select("id").where(F.col("id") == 51).count() == 1
    fresh = _spark_flagged(spark_utc, path, {"header": True, "enforceSchema": False}, TYPED)[0]
    assert fresh.where(F.size(QUARANTINE_REASONS_COLUMN) > 0).select("id").count() == 3


def test_p5_13_spark_quoted_text_is_cited_as_it_was_read(spark_utc, tmp_path):
    path = tmp_path / "t.csv"
    path.write_text('id;amount\n1;"12,5"\n2;"abc"\n')
    flagged, _ = _spark_flagged(
        spark_utc, path, {"header": True, "sep": ";"}, {"id": "int", "amount": "double"}
    )
    assert _reasons(flagged) == {
        1: ["conversion: amount='12,5' vers double"],
        2: ["conversion: amount='abc' vers double"],
    }


def test_p5_13_a_long_text_is_cut_in_the_reason(spark_utc, tmp_path):
    long = "9" * 300 + "x"
    path = tmp_path / "t.csv"
    path.write_text(f"id,amount\n1,{long}\n")
    flagged, _ = _spark_flagged(
        spark_utc, path, {"header": True}, {"id": "int", "amount": "double"}
    )
    (reason,) = _reasons(flagged)[1]
    assert reason == conversion_reason("amount", long, "double")
    assert len(reason) == len("conversion: amount='' vers double") + TEXT_LIMIT


# ---------------------------------------------------------------------------
# Spark = Polars, valeur par valeur
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("col_type", list(VALUES))
def test_p5_13_both_engines_flag_the_same_values(spark_utc, tmp_path, col_type):
    path = tmp_path / f"{col_type}.csv"
    lines = [
        f'{i},"{v}"' if "," in v and not v.startswith('"') else f"{i},{v}"
        for i, v in enumerate(VALUES[col_type])
    ]
    path.write_text("id,c\n" + "\n".join(lines) + "\n", encoding="utf-8")
    types = {"id": "int", "c": col_type}

    spark, _ = _spark_flagged(spark_utc, path, {"header": True, "enforceSchema": False}, types)
    polars = read_file(str(path), _config("polars", {}, types), flag_conversions=True)
    expected = _reasons(spark)
    got = {
        row[0]: list(row[1])
        for row in polars.select("id", QUARANTINE_REASONS_COLUMN).collect().rows()
    }
    diffs = {VALUES[col_type][i]: (expected[i], got[i]) for i in expected if expected[i] != got[i]}
    assert not diffs, diffs
    assert col_type == "string" or any(expected.values())  # le corpus a bien des valeurs fautives


def test_p5_13_polars_reasons_match_the_reference_definition(tmp_path):
    path = tmp_path / "t.csv"
    path.write_text('id,amount\n1,"12,5"\n2,' + "9" * 150 + "z\n3,\n")
    frame = read_file(
        str(path),
        _config("polars", {}, {"id": "int", "amount": "double"}),
        flag_conversions=True,
    )
    rows = frame.select("id", QUARANTINE_REASONS_COLUMN).collect().rows()
    assert rows == [
        (1, [conversion_reason("amount", "12,5", "double")]),
        (2, [conversion_reason("amount", "9" * 150 + "z", "double")]),
        (3, []),
    ]


def test_p5_13_the_corrupt_record_column_alone_is_not_the_criterion(spark_utc, tmp_path):
    """Le fait qui fonde le choix de conception (PySpark 4.3.0) : `columnNameOfCorruptRecord`
    marque aussi les lignes trop courtes ou trop longues, que Spark lit sans erreur ;
    la règle de Polars (texte non vide qui devient nul) ne les désigne pas."""
    from pyspark.sql.types import StringType, StructType

    from pipeline.engine.spark.types import build_schema

    path = tmp_path / "t.csv"
    path.write_text("id,amount\n1,1.5\n2\n3,1.5,extra\n4,x\n")
    schema = build_schema({"id": "int", "amount": "double"})
    schema = StructType([*schema.fields]).add("_corrupt", StringType())
    frame = (
        spark_utc.read.options(header=True, mode="PERMISSIVE", columnNameOfCorruptRecord="_corrupt")
        .schema(schema)
        .csv(str(path))
    )
    marked = {row["id"] for row in frame.where(F.col("_corrupt").isNotNull()).collect()}
    assert marked == {2, 3, 4}  # la ligne courte, la ligne longue, la vraie valeur fautive
    flagged = _spark_flagged(spark_utc, path, {"header": True}, {"id": "int", "amount": "double"})
    assert {k for k, v in _reasons(flagged[0]).items() if v} == {4}
