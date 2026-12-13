"""P5-5 : la config proposée depuis un fichier exemple est valide, déterministe, se relit
sans colonne vidée par un mauvais type, et les collisions sont refusées."""

from pathlib import Path

import polars as pl
import pytest
import yaml

from pipeline.config import SourceConfig
from pipeline.engine.polars.reader import read_file as polars_read
from pipeline.file_reader.base_reader import BaseFileReader
from pipeline.onboarding import OnboardingError, _overlap, onboard
from scripts.onboard_source import main

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "onboarding"
CSV = FIXTURES / "achats_20261101.csv"
LATIN1 = FIXTURES / "ventes_latin1_2026-12-01.csv"
XLSX = FIXTURES / "tickets_2026.xlsx"
PARQUET = FIXTURES / "stock_01.parquet"
CASES = [
    (CSV, "polars"),
    (CSV, "spark"),
    (LATIN1, "spark"),  # D7 : Polars ne lit que l'UTF-8
    (XLSX, "polars"),
    (XLSX, "spark"),
    (PARQUET, "polars"),
    (PARQUET, "spark"),
]


@pytest.mark.parametrize(("path", "engine"), CASES, ids=lambda v: getattr(v, "name", v))
def test_p5_5_each_fixture_reads_back_without_an_emptied_column(path, engine, spark_utc):
    config = SourceConfig.model_validate(yaml.safe_load(onboard(path, "demo", engine).text))
    if engine == "polars":
        frame = polars_read(str(path), config).collect()
        rows, nulls = frame.height, {c: frame[c].null_count() for c in frame.columns}
    else:
        data = BaseFileReader(spark_utc).read_file(str(path), config=config).collect()
        rows = len(data)
        nulls = {c: sum(row[c] is None for row in data) for c in data[0].asDict()}
    assert rows >= 2
    assert [c for c, n in nulls.items() if n == rows and c != "commentaire"] == []


def test_p5_5_inferences_of_the_fixtures(monkeypatch):
    monkeypatch.delenv("PIPELINE_DEFAULT_ENGINE", raising=False)  # le défaut du produit
    csv = onboard(CSV, "achats").config
    assert csv["source"] == {
        "name": "achats",
        "format": "csv",
        "patterns": ["achats_*.csv"],
        "engine": "polars",
    }
    assert csv["reader"]["options"] == {"has_header": True, "separator": ","}
    assert list(csv["reader"]["columns_type"].values()) == [
        "int",
        "string",
        "double",
        "boolean",
        "date",
        "timestamp",
        "long",
    ]
    latin = onboard(LATIN1, "ventes")
    assert latin.config["source"]["engine"] == "spark"
    assert latin.config["reader"]["options"]["encoding"] == "ISO-8859-1"
    assert latin.config["reader"]["options"]["delimiter"] == ";"
    assert latin.config["reader"]["columns_type"]["code_postal"] == "string"  # zéros en tête
    assert any("ISO-8859-1" in w for w in latin.warnings)
    with pytest.raises(OnboardingError, match="iconv"):
        onboard(LATIN1, "ventes", "polars")


@pytest.mark.parametrize("path", [CSV, LATIN1, XLSX, PARQUET], ids=lambda p: p.name)
def test_p5_5_same_file_same_yaml(path):
    assert onboard(path, "demo").text == onboard(path, "demo").text


def test_p5_5_no_header_quotes_and_newlines(tmp_path):
    path = tmp_path / "log_1.csv"
    path.write_text('1,"said ""hi""",2.5\n2,"two\nlines",3\n')
    config = onboard(path, "log", "spark").config
    assert config["reader"]["options"] == {
        "header": False,
        "delimiter": ",",
        "encoding": "UTF-8",
        "escape": '"',
        "multiLine": True,
    }
    assert list(config["reader"]["columns_type"]) == ["column_1", "column_2", "column_3"]


@pytest.mark.parametrize(
    ("data", "message"),
    [
        ("id;w\n1;cœur 5 €\n".encode("cp1252"), "WINDOWS-1252"),
        ("id;w\n1;été\n".encode() + "2;café\n".encode("latin-1"), "mélange"),
    ],
    ids=["cp1252", "half-utf8"],
)
def test_p5_5_no_silent_latin1_fallback(tmp_path, data, message):
    path = tmp_path / "w_1.csv"
    path.write_bytes(data)
    with pytest.raises(OnboardingError, match=message):
        onboard(path, "w")


def test_p5_5_backslash_at_the_end_of_a_quoted_field(tmp_path, spark_utc):
    path = tmp_path / "bs_1.csv"
    path.write_text('id,folder,n\n1,"C:\\temp\\",5\n2,"D:\\x",6\n')
    config = onboard(path, "bs", "spark").config
    data = BaseFileReader(spark_utc).read_file(
        str(path), config=SourceConfig.model_validate(config)
    )
    assert [tuple(r) for r in data.collect()] == [(1, "C:\\temp\\", 5), (2, "D:\\x", 6)]


def test_p5_5_accepted_values_need_repeated_values(tmp_path):
    path = tmp_path / "people_1.csv"
    path.write_text("email,kind\na@x.fr,pro\nb@x.fr,pro\nc@x.fr,perso\nd@x.fr,perso\n")
    checks = onboard(path, "people").config["quality"]["checks"]
    assert [c["column"] for c in checks if c["type"] == "accepted_values"] == ["kind"]


def test_p5_5_parquet_decimal(tmp_path):
    path = tmp_path / "dec_1.parquet"
    pl.DataFrame({"price": ["1.50", "2.25"]}).cast(pl.Decimal(10, 2)).write_parquet(path)
    assert "min: 1.5, max: 2.25" in onboard(path, "dec").text


@pytest.mark.parametrize(
    ("first", "second", "expected"),
    [
        ("ventes_*.csv", "*_2026.csv", True),
        ("ventes_*.csv", "ventes_*.txt", False),
        ("a?.csv", "ab.csv", True),
        ("orders_*.csv", "polars_orders_*.csv", False),
    ],
)
def test_p5_5_pattern_overlap(first, second, expected):
    assert _overlap(first, second) is expected


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.setenv("PIPELINE_CONFIG_ROOT", str(tmp_path))
    return tmp_path


def test_p5_5_refusals(root, capsys):
    assert main([str(CSV), "--name", "achats"]) == 0
    written = (root / "sources" / "achats.yaml").read_text()

    assert main([str(CSV), "--name", "achats"]) == 1
    assert "FORCE=1" in capsys.readouterr().err
    assert main([str(CSV), "--name", "achats", "--force"]) == 0
    assert (root / "sources" / "achats.yaml").read_text() == written

    assert main([str(CSV), "--name", "achats", "--output", str(root / "other.yaml")]) == 1
    assert "déjà pris" in capsys.readouterr().err
    assert main([str(CSV), "--name", "autre"]) == 1
    assert "recouvre" in capsys.readouterr().err
    assert not (root / "sources" / "autre.yaml").exists()


def test_p5_5_nested_lake_table_and_bad_input_are_refused(root, tmp_path, capsys):
    other = yaml.safe_load(onboard(XLSX, "deep").text)
    other["storage"] = other["storage"] | {"raw_path": "raw/achats/x"}
    (root / "sources").mkdir()
    (root / "sources" / "deep.yaml").write_text(yaml.safe_dump(other))
    assert main([str(CSV), "--name", "achats"]) == 1
    assert "imbriquées" in capsys.readouterr().err

    digits = tmp_path / "2026.csv"
    digits.write_text("a,b\n1,2\n")
    empty = tmp_path / "vide_1.csv"
    empty.write_text("a,b\n")
    broken = tmp_path / "broken_1.parquet"
    broken.write_text("not parquet")
    for path, message in [(digits, "préfixe"), (empty, "aucune ligne"), (broken, "illisible")]:
        assert main([str(path), "--name", "x"]) == 1
        assert message in capsys.readouterr().err


def test_p5_5_the_typed_fixtures_still_match_their_content():
    assert pl.read_parquet(PARQUET).columns == ["ticket_id", "state", "cost", "day"]
    assert pl.read_excel(XLSX).height == 2
