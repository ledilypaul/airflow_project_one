"""P5-9: `compare` (pur), les politiques et le plan de lecture."""

import json

import pytest

from pipeline.config import SourceConfig
from pipeline.config.models import SchemaDriftSection
from pipeline.schema.drift import (
    SchemaDriftFailed,
    compare,
    drift_results,
    expected_from_columns_type,
    unjudged_types,
)
from pipeline.schema.model import Column, Schema
from pipeline.schema.observe import observe_file

DECLARED = {"id": "long", "country": "string", "amount": "double"}


def _observed(*columns, sampled=True):
    """(nom, type inféré[, types convertibles]) -> Schema."""
    built = []
    for name, inferred, *rest in columns:
        convertible = frozenset(rest[0] if rest else {inferred, "string"}) if sampled else None
        built.append(Column(name, inferred, convertible, 5 if sampled else 0))
    return Schema(tuple(built))


def _compare(observed, policy=None, declared=DECLARED):
    return compare(
        expected_from_columns_type(declared), observed, policy or SchemaDriftSection(), typed=True
    )


CONFORMING = _observed(
    ("id", "int", {"int", "long", "double", "string"}), ("country", "string"), ("amount", "double")
)


def test_p5_9_conforming_file_has_no_drift():
    report = _compare(CONFORMING)
    assert report.drifts == () and report.plan is None and not report.blocking


def test_p5_9_removed_added_and_probable_rename():
    observed = _observed(
        ("id", "int", {"int", "long", "double", "string"}),
        ("countries", "string"),
        ("amount", "double"),
    )
    report = _compare(observed, declared={**DECLARED, "country": "string"})
    kinds = {d.kind: d for d in report.drifts}
    assert kinds["removed"].columns == ("country",) and kinds["removed"].action == "fail"
    assert kinds["added"].columns == ("countries",) and kinds["added"].action == "warn"
    # 'country' / 'countries' : 12/16 = 0,75 < 0,8, donc pas de renommage ...
    assert report.renames == ()
    close = _observed(
        ("id", "int", {"long", "string"}), ("country_", "string"), ("amount", "double")
    )
    report = _compare(close)
    assert report.renames == (("country", "country_"),)
    assert report.message == (
        "schema drift: removed [country]; added [country_] (probable rename: country -> country_)"
    )


def test_p5_9_rename_is_only_an_explanation_it_triggers_no_policy():
    policy = SchemaDriftSection(on_added="ignore", on_removed="ignore")
    report = _compare(
        _observed(("id", "int", {"long"}), ("country_", "string"), ("amount", "double")), policy
    )
    assert report.renames and report.reported == [] and not report.blocking


def test_p5_9_reordered_is_detected_by_name_case_insensitively():
    shuffled = _observed(
        ("AMOUNT", "double"), ("Id", "int", {"long", "string"}), ("country", "string")
    )
    report = _compare(shuffled)
    assert [d.kind for d in report.drifts] == ["reordered"]
    assert report.plan.file_columns == (("amount", "double"), ("id", "long"), ("country", "string"))
    assert report.plan.select == ("id", "country", "amount")


@pytest.mark.parametrize(
    ("values", "drifted"),
    [
        ({"string"}, True),  # aucune valeur ne se convertit en long
        ({"long", "double", "string"}, False),
        ({"double", "string"}, True),  # 1.5 ne se convertit pas en long
    ],
)
def test_p5_9_type_change_needs_every_non_empty_value_to_fail(values, drifted):
    observed = _observed(("id", "string", values), ("country", "string"), ("amount", "double"))
    report = _compare(observed)
    assert bool(report.drifts) is drifted


def test_p5_9_a_column_with_no_value_never_changes_type():
    empty = Schema(
        (
            Column("id", "string", frozenset(), 0),
            Column("country", "string", frozenset(), 0),
            Column("amount", "string", frozenset(), 0),
        )
    )
    assert _compare(empty).drifts == ()


def test_p5_9_without_a_sample_two_different_types_are_a_change():
    expected = Schema((Column("a", "string"), Column("b", "string")))
    observed = Schema((Column("a", "long"), Column("b", "string")))  # string -> long: narrower
    report = compare(expected, observed, SchemaDriftSection(), typed=False)
    assert [(d.kind, d.columns) for d in report.drifts] == [("type_change", ("a",))]


def test_p5_9_accepted_added_is_not_written_and_missing_is_filled():
    policy = SchemaDriftSection(on_added="ignore", on_removed="warn")
    observed = _observed(("extra", "string"), ("id", "int", {"long"}), ("country", "string"))
    report = _compare(observed, policy)
    assert not report.blocking
    assert report.plan.file_columns == (("extra", "string"), ("id", "long"), ("country", "string"))
    assert report.plan.select == ("id", "country", "amount")
    assert report.plan.missing == (("amount", "double"),)
    assert report.written.names == ["id", "country"]  # la référence du fichier suivant
    assert [d.kind for d in report.reported] == ["removed"]  # `ignore` : rien n'est signalé


def test_p5_9_untyped_plan_reads_by_name_without_filling():
    expected = Schema((Column("a", "string"), Column("b", "string")))
    observed = Schema((Column("B", "string"), Column("c", "string")))
    report = compare(expected, observed, SchemaDriftSection(on_removed="warn"), typed=False)
    assert report.plan.file_columns is None
    assert report.plan.select == ("B",) and report.plan.missing == ()


def test_p5_9_results_one_row_per_reported_case_with_json_message():
    policy = SchemaDriftSection(on_added="ignore")
    observed = _observed(("extra", "string"), ("id", "int", {"long"}), ("amount", "double"))
    results = drift_results(_compare(observed, policy))
    assert [(r.name, r.status, r.severity) for r in results] == [
        ("schema_drift(removed)", "fail", "error")
    ]
    assert json.loads(results[0].message)["columns"] == ["country"]
    assert json.loads(results[0].check.model_dump_json())["policy"] == "fail"


def test_p5_9_failed_message_and_determinism():
    report = _compare(_observed(("id", "int", {"long"}), ("amount", "double")))
    error = SchemaDriftFailed(report)
    assert str(error) == "schema drift: removed [country]" and error.deterministic
    assert not SchemaDriftFailed(report, notes=["drift not recorded: disk full"]).deterministic


def test_p5_9_reference_round_trip_through_json():
    schema = _observed(("a", "int"), ("b", "string"))
    assert Schema.from_json(json.loads(json.dumps(schema.to_json()))).names == ["a", "b"]


@pytest.mark.parametrize(
    ("fmt", "expected", "observed", "joined"),
    [
        ("csv", "int", Column("n", "double", frozenset({"double", "string"}), 3), "double"),
        ("csv", "int", Column("n", "long", frozenset({"long", "double", "string"}), 3), "long"),
        ("parquet", "int", Column("n", "long"), "long"),  # int32 -> int64
        ("parquet", "long", Column("n", "double"), "double"),
        ("parquet", "null", Column("n", "string"), "string"),  # a column that was all null
        ("parquet", "date", Column("n", "timestamp"), "timestamp"),
        ("parquet", "int", Column("n", "string"), "string"),
        ("xlsx", "long", Column("n", "double"), "double"),
    ],
)
def test_p5_9_reference_widening_is_not_a_drift(fmt, expected, observed, joined):
    report = compare(
        Schema((Column("n", expected),)), Schema((observed,)), SchemaDriftSection(), typed=False
    )
    assert report.drifts == (), fmt
    assert report.written.columns[0].type == joined  # the next file is compared to the widest
    narrower = compare(
        report.written,
        Schema((Column("n", expected, observed.convertible, observed.non_empty),)),
        SchemaDriftSection(),
        typed=False,
    )
    assert fmt != "csv" or narrower.drifts == ()  # a csv back to ints is still convertible


def test_p5_9_widening_is_one_way_and_a_csv_turned_text_is_still_a_change():
    ints = Schema((Column("n", "long"),))
    # parquet: narrowing and unrelated types are changes
    for observed in ("int", "boolean", "date"):
        report = compare(ints, Schema((Column("n", observed),)), SchemaDriftSection(), typed=False)
        assert [d.kind for d in report.drifts] == ["type_change"], observed
    # csv: values that no longer convert to the reference are not hidden by "everything < string"
    text = Schema((Column("n", "string", frozenset({"string"}), 3),))
    report = compare(ints, text, SchemaDriftSection(), typed=False)
    assert [d.kind for d in report.drifts] == ["type_change"]
    # a column without any value teaches nothing: the reference keeps its type
    empty = Schema((Column("n", "string", frozenset(), 0),))
    assert compare(ints, empty, SchemaDriftSection(), typed=False).written.columns[0].type == "long"


def _spark(options, columns_type):
    return SourceConfig.model_validate(
        {
            "source": {"name": "s", "format": "csv", "patterns": ["*.csv"], "engine": "spark"},
            "reader": {"options": options, "columns_type": columns_type},
            "storage": {"format": "parquet", "mode": "overwrite", "raw_path": "raw/"},
        }
    )


@pytest.mark.parametrize(
    ("options", "column_type", "text"),
    [
        ({"dateFormat": "dd/MM/yyyy"}, "date", "01/02/2026"),
        ({"timestampFormat": "dd/MM/yyyy HH:mm"}, "timestamp", "01/02/2026 10:30"),
        ({"timestampNTZFormat": "dd/MM/yyyy HH:mm"}, "timestamp", "01/02/2026 10:30"),
        ({"nanValue": "n/a"}, "double", "n/a"),
        ({"positiveInf": "plus"}, "float", "plus"),
        ({"negativeInf": "moins"}, "double", "moins"),
        ({"locale": "fr-FR"}, "double", '"1,5"'),
        ({"locale": "fr-FR"}, "int", "1.000"),
    ],
)
def test_p5_9_spark_date_format_is_not_a_type_drift(tmp_path, options, column_type, text):
    """Spark lit ces valeurs avec ses options ; l'observation (règles de Polars) ne les
    convertit pas. Sans `unjudged_types`, la colonne serait un `type_change` (code 7)."""
    file = tmp_path / "a.csv"
    file.write_text(f"id,d\n1,{text}\n")
    config = _spark(
        {"header": True, "enforceSchema": False, **options}, {"id": "long", "d": column_type}
    )
    observed = observe_file(str(file), config)
    expected = expected_from_columns_type(config.reader.columns_type)
    policy = SchemaDriftSection()
    judged = compare(expected, observed, policy, typed=True)
    assert [d.kind for d in judged.drifts] == ["type_change"]  # what the old code did
    report = compare(expected, observed, policy, typed=True, unjudged=unjudged_types(config))
    assert report.drifts == ()
    # the structure is still checked
    gone = Schema((observed.columns[0],))
    kinds = compare(expected, gone, policy, typed=True, unjudged=unjudged_types(config))
    assert [d.kind for d in kinds.drifts] == ["removed"]


def test_p5_9_unjudged_types_only_for_spark_csv_and_the_options_given():
    assert unjudged_types(_spark({"header": True}, {"a": "date"})) == frozenset()
    spark = _spark({"header": True, "dateFormat": "dd/MM/yyyy"}, {"a": "date"})
    assert unjudged_types(spark) == {"date"}
    assert {"int", "long", "float", "double", "date", "timestamp"} == unjudged_types(
        _spark({"header": True, "locale": "fr"}, {"a": "date"})
    )
    assert "string" not in unjudged_types(_spark({"locale": "fr"}, {"a": "date"}))


def test_p5_9_spark_enforce_schema_true_reads_by_position(tmp_path):
    """Sans `enforceSchema: false` (défaut de Spark), les noms de l'en-tête sont ignorés :
    un fichier `identifiant,montant` est conforme à `columns_type: {id, amount}`."""
    file = tmp_path / "a.csv"
    file.write_text("identifiant,montant,extra\n1,2.5,x\n")
    declared = {"id": "long", "amount": "double"}
    policy = SchemaDriftSection()
    for options in ({"header": True}, {"header": True, "enforceSchema": True}):
        config = _spark(options, declared)
        observed = observe_file(str(file), config)
        assert observed.names == ["id", "amount", "_c2"]
        report = compare(expected_from_columns_type(declared), observed, policy, typed=True)
        assert [(d.kind, d.columns) for d in report.drifts] == [("added", ("_c2",))]
    # with `enforceSchema: false` Spark checks the names: the header's names are what counts
    by_name = observe_file(str(file), _spark({"header": True, "enforceSchema": False}, declared))
    assert by_name.names == ["identifiant", "montant", "extra"]
    # the number of columns is still checked: a column short is `removed`
    short = tmp_path / "b.csv"
    short.write_text("identifiant\n1\n")
    observed = observe_file(str(short), _spark({"header": True}, declared))
    report = compare(expected_from_columns_type(declared), observed, policy, typed=True)
    assert [(d.kind, d.columns) for d in report.drifts] == [("removed", ("amount",))]
