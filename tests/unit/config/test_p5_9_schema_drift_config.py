"""P5-9: la section `schema_drift` de la config de source."""

import pytest
import yaml
from pydantic import ValidationError

from pipeline.config import SourceConfig
from pipeline.config.models import SchemaDriftSection

BASE = {
    "source": {"name": "s", "format": "csv", "patterns": ["s_*.csv"], "engine": "spark"},
    "reader": {"options": {"header": True}},
    "storage": {"format": "parquet", "mode": "overwrite", "raw_path": "raw/"},
}


def _config(**extra):
    return SourceConfig.model_validate({**BASE, **extra})


def test_p5_9_defaults_apply_without_the_section():
    assert _config().schema_drift == SchemaDriftSection()
    assert SchemaDriftSection().model_dump() == {
        "on_added": "warn",
        "on_removed": "fail",
        "on_reordered": "fail",
        "on_type_change": "fail",
    }


def test_p5_9_a_partial_section_keeps_the_other_defaults():
    config = _config(schema_drift={"on_removed": "warn"})
    assert (config.schema_drift.on_removed, config.schema_drift.on_added) == ("warn", "warn")


@pytest.mark.parametrize(
    "section", [{"on_add": "warn"}, {"on_added": "skip"}, {"on_added": True}, {"on_removed": None}]
)
def test_p5_9_unknown_key_or_value_is_refused(section):
    with pytest.raises(ValidationError):
        _config(schema_drift=section)


@pytest.mark.parametrize(
    ("reader", "fmt", "engine", "accepted"),
    [
        ({"options": {"header": True}}, "csv", "spark", True),
        ({"options": {}}, "csv", "spark", False),  # Spark : sans `header`, pas d'en-tête
        ({"options": {}}, "csv", "polars", True),  # Polars : `has_header` vaut True
        ({"options": {"has_header": False}}, "csv", "polars", False),
        ({"options": {}}, "parquet", "spark", False),
    ],
)
def test_p5_9_reordered_other_than_fail_needs_a_csv_with_header(reader, fmt, engine, accepted):
    raw = {
        **BASE,
        "source": {**BASE["source"], "format": fmt, "engine": engine, "patterns": [f"*.{fmt}"]},
        "reader": reader,
        "schema_drift": {"on_reordered": "warn"},
    }
    if accepted:
        SourceConfig.model_validate(raw)
    else:
        with pytest.raises(ValidationError, match="on_reordered"):
            SourceConfig.model_validate(raw)
    # `fail` (the default) is always valid
    SourceConfig.model_validate({**raw, "schema_drift": {"on_reordered": "fail"}})


@pytest.mark.parametrize(
    ("options", "accepted"),
    [
        ({"header": True}, False),  # Spark applies columns_type by position, names ignored
        ({"header": True, "enforceSchema": True}, False),
        ({"header": True, "enforceSchema": False}, True),
    ],
)
def test_p5_9_spark_enforce_schema_true_reads_by_position(options, accepted):
    raw = {
        **BASE,
        "reader": {"options": options, "columns_type": {"id": "long"}},
        "schema_drift": {"on_reordered": "warn"},
    }
    if accepted:
        SourceConfig.model_validate(raw)
    else:
        with pytest.raises(ValidationError, match="enforceSchema"):
            SourceConfig.model_validate(raw)
    # without a declared schema the names come from the header whatever enforceSchema says
    raw["reader"] = {"options": options}
    SourceConfig.model_validate(raw)


def test_p5_9_example_configs_are_unchanged_by_the_default_policy():
    from pathlib import Path

    root = Path(__file__).resolve().parents[3] / "examples" / "config" / "sources"
    for path in root.glob("*.yaml"):
        assert "schema_drift" not in yaml.safe_load(path.read_text())
