"""P5-9: `compare` (pur), les politiques et le plan de lecture."""

import json

import pytest

from pipeline.config.models import SchemaDriftSection
from pipeline.schema.drift import (
    SchemaDriftFailed,
    compare,
    drift_results,
    expected_from_columns_type,
)
from pipeline.schema.model import Column, Schema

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
    expected = Schema((Column("a", "long"), Column("b", "string")))
    observed = Schema((Column("a", "string"), Column("b", "string")))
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
