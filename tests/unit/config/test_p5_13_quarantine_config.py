"""P5-13 : la section `quarantine` et la sévérité `quarantine`, validées au
chargement. `pipeline.config` reste sans moteur (PySpark, Polars)."""

from pathlib import Path

import pytest

from pipeline.config import ConfigError, SourceConfig, SourceRegistry, load_source_config
from pipeline.config.quality import (
    QUARANTINE_COLUMNS,
    QUARANTINE_ZONE,
    QuarantineCheck,
)

STORAGE = {
    "table_name": "orders",
    "format": "parquet",
    "mode": "overwrite",
    "raw_path": "raw/",
    "staging_path": "staging/",
}


def _config(checks=None, *, quarantine=None, columns_type=None, options=None, **extra) -> dict:
    config = {
        "source": {"name": "orders", "format": "csv", "patterns": ["orders_*.csv"]},
        "reader": {"options": options if options is not None else {"header": True}},
        "storage": dict(STORAGE),
        **extra,
    }
    if columns_type is not None:
        config["reader"]["columns_type"] = columns_type
    if checks is not None:
        config["quality"] = {"checks": checks}
    if quarantine is not None:
        config["quarantine"] = quarantine
    return config


def _error(config: dict, tmp_path: Path) -> str:
    import yaml

    path = tmp_path / "sources" / "bad.yaml"
    path.parent.mkdir(exist_ok=True)
    path.write_text(yaml.safe_dump(config))
    with pytest.raises(ConfigError) as exc_info:
        load_source_config(path)
    return str(exc_info.value)


TYPED = {"order_id": "int", "amount": "double"}


def test_p5_13_default_ratio_and_targets():
    config = SourceConfig.model_validate(_config(quarantine={}, columns_type=TYPED))
    assert config.quarantine.max_ratio == 0.05
    assert QUARANTINE_ZONE == "quarantine"
    assert config.quarantine_target == "quarantine/orders"
    assert config.quarantine_zone_target == "quarantine/orders"


def test_p5_13_without_section_nothing_changes():
    config = SourceConfig.model_validate(_config(columns_type=TYPED))
    assert config.quarantine is None
    assert config.quarantine_target is None
    # La partition d'une ancienne quarantaine est retirée même sans section.
    assert config.quarantine_zone_target == "quarantine/orders"


def test_p5_13_no_staging_means_no_quarantine_zone():
    raw = _config(columns_type=TYPED)
    raw["storage"].pop("staging_path")
    assert SourceConfig.model_validate(raw).quarantine_zone_target is None


@pytest.mark.parametrize("ratio", [0, 0.0, 1, 1.0, 0.5, 1e-9])
def test_p5_13_max_ratio_bounds_are_inclusive(ratio):
    config = SourceConfig.model_validate(
        _config(quarantine={"max_ratio": ratio}, columns_type=TYPED)
    )
    assert config.quarantine.max_ratio == ratio


@pytest.mark.parametrize("ratio", [-0.1, 1.01, 5, True, "5%", "0.05", None, float("nan")])
def test_p5_13_max_ratio_outside_0_1_is_refused(tmp_path, ratio):
    message = _error(_config(quarantine={"max_ratio": ratio}, columns_type=TYPED), tmp_path)
    assert "quarantine.max_ratio" in message


def test_p5_13_unknown_key_is_refused(tmp_path):
    message = _error(_config(quarantine={"max_percent": 5}, columns_type=TYPED), tmp_path)
    assert "quarantine.max_percent" in message


def test_p5_13_requires_a_staging_zone(tmp_path):
    raw = _config(quarantine={}, columns_type=TYPED)
    raw["storage"].pop("staging_path")
    assert "quarantine: exige storage.staging_path" in _error(raw, tmp_path)


def test_p5_13_section_with_nothing_to_quarantine_is_refused(tmp_path):
    message = _error(_config(quarantine={}), tmp_path)  # csv sans columns_type, sans contrôle
    assert "rien ne peut écarter une ligne" in message
    raw = _config(quarantine={}, columns_type=TYPED)
    raw["source"]["format"] = "parquet"
    raw["reader"] = {}
    assert "rien ne peut écarter une ligne" in _error(raw, tmp_path)


def test_p5_13_a_check_with_severity_quarantine_is_enough(tmp_path):
    raw = _config([{"type": "not_null", "column": "id", "severity": "quarantine"}], quarantine={})
    raw["source"]["format"] = "parquet"
    raw["reader"] = {}
    assert SourceConfig.model_validate(raw).quarantine is not None


@pytest.mark.parametrize(
    "check",
    [
        {"type": "not_null", "column": "order_id"},
        {"type": "accepted_values", "column": "order_id", "values": ["1"]},
        {"type": "range", "column": "order_id", "min": 0},
        {"type": "regex", "column": "order_id", "pattern": "^1"},
    ],
)
def test_p5_13_row_checks_accept_severity_quarantine(check):
    config = SourceConfig.model_validate(
        _config([{**check, "severity": "quarantine"}], quarantine={}, columns_type=TYPED)
    )
    assert config.quality.checks[0].severity == "quarantine"


@pytest.mark.parametrize(
    "check, what",
    [
        ({"type": "unique", "columns": ["order_id"]}, "l'unicité d'une combinaison"),
        ({"type": "row_count", "min": 1}, "le nombre de lignes du fichier"),
    ],
)
def test_p5_13_file_wide_checks_refuse_severity_quarantine(tmp_path, check, what):
    raw = _config([{**check, "severity": "quarantine"}], quarantine={}, columns_type=TYPED)
    message = _error(raw, tmp_path)
    assert f"severity: quarantine refusée sur {check['type']}" in message
    assert what in message
    assert "quality.checks.0" in message


def test_p5_13_severity_quarantine_needs_the_section(tmp_path):
    raw = _config([{"type": "not_null", "column": "order_id", "severity": "quarantine"}])
    message = _error(raw, tmp_path)
    assert "exige une section `quarantine`" in message


def test_p5_13_section_error_is_not_masked_by_another_field_error(tmp_path):
    # Une erreur de forme dans `quarantine` n'empêche pas de voir l'autre erreur croisée.
    raw = _config(
        [{"type": "not_null", "column": "nope"}],
        quarantine={"max_ratio": 2},
        columns_type=TYPED,
    )
    message = _error(raw, tmp_path)
    assert "quarantine.max_ratio" in message
    assert "'nope'" in message  # contrôle croisé d'une section valide
    assert "exige une section" not in message  # forme invalide : la règle n'est pas jugée


@pytest.mark.parametrize("name", QUARANTINE_COLUMNS)
def test_p5_13_columns_named_like_the_quarantine_columns_are_refused(tmp_path, name):
    raw = _config(quarantine={}, columns_type={"order_id": "int", name: "string"})
    assert f"{name!r} réservé" in _error(raw, tmp_path)


@pytest.mark.parametrize("field", ["raw_path", "staging_path"])
@pytest.mark.parametrize("value", ["quarantine/", "Quarantine/x/", "QUARANTINE"])
def test_p5_13_quarantine_zone_is_reserved(tmp_path, field, value):
    raw = _config(columns_type=TYPED)
    raw["storage"][field] = value
    message = _error(raw, tmp_path)
    assert f"storage.{field}" in message
    assert "réservée" in message
    assert "'quarantine'" in message


def test_p5_13_zone_merely_starting_with_quarantine_is_accepted():
    raw = _config(columns_type=TYPED)
    raw["storage"].update(raw_path="quarantine_raw/", staging_path="zones/quarantine/")
    assert SourceConfig.model_validate(raw).raw_target == "quarantine_raw/orders"


@pytest.mark.parametrize("mode", ["DROPMALFORMED", "FAILFAST"])
def test_p5_13_spark_mode_other_than_permissive_is_refused(tmp_path, mode):
    raw = _config(
        quarantine={},
        columns_type=TYPED,
        options={"header": True, "mode": mode},
        source=None,
    )
    raw["source"] = {**_config()["source"], "engine": "spark"}
    assert "reader.options.mode" in _error(raw, tmp_path)


def test_p5_13_spark_permissive_mode_is_accepted_and_corrupt_column_option_is_not(tmp_path):
    source = {**_config()["source"], "engine": "spark"}
    raw = _config(quarantine={}, columns_type=TYPED, options={"mode": "permissive"})
    raw["source"] = source
    assert SourceConfig.model_validate(raw).quarantine is not None
    raw["reader"]["options"] = {"columnNameOfCorruptRecord": "_bad"}
    assert "columnNameOfCorruptRecord" in _error(raw, tmp_path)


def test_p5_13_quarantine_tables_differing_only_by_case_are_refused(tmp_path):
    def _source(name, table):
        raw = _config(columns_type=TYPED, quarantine={})
        raw["source"] = {"name": name, "format": "csv", "patterns": [f"{name}_*.csv"]}
        raw["storage"] = {
            **STORAGE,
            "table_name": table,
            "raw_path": f"raw_{name}/",
            "staging_path": f"staging_{name}/",
        }
        return raw

    import yaml

    root = tmp_path / "cfg"
    (root / "sources").mkdir(parents=True)
    (root / "defaults").mkdir()
    (root / "pipeline.yaml").write_text("default_directories: ['./data/']\n")
    for name, table in (("a", "Orders"), ("b", "orders")):
        (root / "sources" / f"{name}.yaml").write_text(yaml.safe_dump(_source(name, table)))
    with pytest.raises(ConfigError) as exc_info:
        SourceRegistry.from_directory(root)
    assert "identiques à la casse près" in str(exc_info.value)
    assert "'quarantine/Orders'" in str(exc_info.value)


def test_p5_13_quarantine_check_row_is_not_declarable():
    # Comme `schema_drift` : produit par le job, hors de l'union des contrôles du YAML.
    assert QuarantineCheck(max_ratio=0.05).check_name == "quarantine"
    with pytest.raises(ValueError):
        SourceConfig.model_validate(
            _config([{"type": "quarantine", "max_ratio": 0.1}], columns_type=TYPED)
        )
