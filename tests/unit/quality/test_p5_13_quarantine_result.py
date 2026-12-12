"""P5-13 : le résultat `quarantine` d'un fichier, la sévérité `quarantine` des
contrôles et leur statut, sans moteur."""

import pytest
from pydantic import TypeAdapter

from pipeline.config.quality import QualityCheck
from pipeline.quality.quarantine import conversion_reason, quarantine_result
from pipeline.quality.results import (
    ERROR,
    FAIL,
    PASS,
    QUARANTINE,
    QualityChecksFailed,
    check_result,
    result_rows,
)

CHECKS = TypeAdapter(QualityCheck)


def _check(severity: str, **extra):
    return CHECKS.validate_python(
        {"type": "not_null", "column": "id", "severity": severity, **extra}
    )


def test_p5_13_no_rejected_row_passes():
    result = quarantine_result(0.05, total=100, unconvertible=0, by_checks=0)
    assert (result.status, result.failed_rows, result.checked_rows, result.message) == (
        PASS,
        0,
        100,
        None,
    )
    assert not result.blocking


def test_p5_13_under_the_threshold_the_file_goes_on():
    result = quarantine_result(0.05, total=100, unconvertible=2, by_checks=1)
    assert result.status == QUARANTINE
    assert result.failed_rows == 3
    assert result.message == (
        "3 of 100 rows (3.0%) quarantined (max_ratio 0.05): 2 unconvertible, 1 by quality checks"
    )
    assert not result.blocking


@pytest.mark.parametrize(
    "ratio, rejected, total, status",
    [
        (0.05, 5, 100, QUARANTINE),  # exactement le seuil : pas au-dessus
        (0.05, 6, 100, FAIL),
        (0.29, 29, 100, QUARANTINE),  # 0.29 * 100 vaut 28.999999999999996 en flottant
        (0.3, 3, 10, QUARANTINE),
        (0, 1, 1000, FAIL),  # 0 : toute ligne écartée fait échouer le fichier
        (1, 10, 10, QUARANTINE),  # 1 : le fichier n'échoue jamais
    ],
)
def test_p5_13_the_threshold_is_exclusive(ratio, rejected, total, status):
    result = quarantine_result(ratio, total=total, unconvertible=rejected, by_checks=0)
    assert result.status == status


def test_p5_13_above_the_threshold_it_is_a_deterministic_blocking_failure():
    result = quarantine_result(0.05, total=10, unconvertible=1, by_checks=2)
    assert result.status == FAIL and result.blocking
    assert result.message.endswith(
        "above quarantine.max_ratio 0.05: 1 unconvertible, 2 by quality checks; "
        "the file is rejected"
    )
    failed = QualityChecksFailed([result])
    assert failed.deterministic  # code 6, jamais rejoué
    assert str(failed).startswith("quality checks failed: quarantine: 3 of 10 rows (30.0%)")


def test_p5_13_the_result_row_records_the_rule():
    (row,) = result_rows(
        [quarantine_result(0.2, total=10, unconvertible=1, by_checks=0)], source_name="orders"
    )
    assert row[:6] == ("orders", "quarantine", "quarantine", [], "error", QUARANTINE)
    assert row[6:8] == (1, 10)
    assert '"max_ratio":0.2' in row[9]


def test_p5_13_a_quarantine_check_never_blocks_unless_it_could_not_run():
    check = _check("quarantine")
    failing = check_result(check, failed=3, total=10, error=None)
    assert (failing.status, failing.failed_rows, failing.message) == (QUARANTINE, 3, "3 rows")
    assert not failing.blocking
    assert check_result(check, failed=0, total=10, error=None).status == PASS
    broken = check_result(check, failed=None, total=10, error="column 'id' not found")
    assert broken.status == ERROR and broken.blocking
    assert not QualityChecksFailed([broken]).deterministic  # la cause peut être passagère


def test_p5_13_the_other_severities_are_unchanged():
    assert check_result(_check("error"), 2, 10, None).status == FAIL
    assert check_result(_check("warn"), 2, 10, None).status == "warn"
    assert not check_result(_check("warn"), None, 10, "boom").blocking
    assert check_result(_check("error"), 2, 10, None).blocking


def test_p5_13_reason_of_a_conversion_is_cut_at_the_text_limit():
    assert conversion_reason("amount", "12,5", "double") == "conversion: amount='12,5' vers double"
    assert conversion_reason("a", "x" * 150, "int") == f"conversion: a='{'x' * 100}' vers int"
