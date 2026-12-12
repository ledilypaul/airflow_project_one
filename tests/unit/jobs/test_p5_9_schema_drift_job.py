"""P5-9: la dérive dans l'orchestration commune (moteur Polars, sans Spark) :
la référence d'une source sans `columns_type` est le dernier fichier `processed`,
code 7 avant 6 (D4), 1 avant 7, mémoire du schéma dans `file_list`."""

from unittest.mock import patch

import pyarrow.parquet as pq
import pytest
import yaml

from pipeline.jobs import ingest, polars_job
from pipeline.schema.model import Schema

CSV = {"source": {"name": "feed", "format": "csv", "patterns": ["feed_*.csv"], "engine": "polars"}}
STORAGE = {"format": "parquet", "mode": "overwrite", "raw_path": "raw/", "staging_path": "staging/"}
RUN = "manual__p5_9"


class Memory:
    """`file_list.observed_schema` en mémoire, à la place de Postgres."""

    def __init__(self):
        self.saved: dict[int, dict] = {}
        self.statuses: dict[int, str] = {}
        self.messages: dict[int, str | None] = {}

    def load(self, source_name, *, exclude_id, file_path=None):
        self.asked = (source_name, exclude_id, file_path)
        ids = [i for i in self.saved if i != exclude_id and self.statuses.get(i) == "processed"]
        return self.saved[max(ids)] if ids else None

    def save(self, file_id, schema):
        self.saved[file_id] = schema

    def update(self, file_id, status, error_message=None):
        self.statuses[file_id] = status
        self.messages[file_id] = error_message


def _run(tmp_path, monkeypatch, memory, files, config=None, defaults=None):
    root = tmp_path / "config"
    (root / "sources").mkdir(parents=True, exist_ok=True)
    (root / "defaults").mkdir(exist_ok=True)
    (root / "sources" / "feed.yaml").write_text(
        yaml.safe_dump({**CSV, "storage": STORAGE, **(config or {})})
    )
    for name, raw in (defaults or {}).items():
        (root / "defaults" / f"{name}.yaml").write_text(yaml.safe_dump(raw))
    rows = []
    for file_id, (name, text) in files.items():
        path = tmp_path / "data" / name
        path.parent.mkdir(exist_ok=True)
        path.write_text(text)
        rows.append({"id": file_id, "file_path": str(path), "source_name": "feed"})
    monkeypatch.setenv("LAKE_ROOT", str(tmp_path / "lake"))
    monkeypatch.setattr(polars_job, "CONFIG_ROOT", root)
    with (
        patch.object(ingest, "list_file_from_db", return_value=rows),
        patch.object(ingest, "update_file_status", memory.update),
        patch.object(ingest, "load_reference_schema", memory.load),
        patch.object(ingest, "save_observed_schema", memory.save),
        pytest.raises(SystemExit) as exc,
    ):
        polars_job.main(run_id=RUN)
    return exc.value.code


def test_p5_9_first_file_is_the_reference_then_the_next_is_compared(tmp_path, monkeypatch):
    memory = Memory()
    assert _run(tmp_path, monkeypatch, memory, {1: ("feed_1.csv", "a,b\n1,x\n")}) == 0
    assert [c["name"] for c in memory.saved[1]["columns"]] == ["a", "b"]
    assert memory.asked == ("feed", 1, None)  # dedicated source: keyed by source, not by file

    # Same shape: nothing. Then a column removed: 7, nothing read, `failed`.
    assert _run(tmp_path, monkeypatch, memory, {2: ("feed_2.csv", "a,b\n2,y\n")}) == 0
    code = _run(tmp_path, monkeypatch, memory, {3: ("feed_3.csv", "a\n3\n")})
    assert code == 7
    assert memory.statuses[3] == "failed"
    assert memory.messages[3] == "schema drift: removed [b]"
    assert 3 not in memory.saved  # a failed file never becomes the reference
    lake = tmp_path / "lake"
    assert not list((lake / "raw").rglob("*feed_3.csv*"))
    assert not list((lake / "staging").rglob("*feed_3.csv*"))
    assert list((lake / "quality").rglob("*feed_3.csv*"))  # the drift is recorded


def test_p5_9_added_column_is_accepted_by_default_and_not_written(tmp_path, monkeypatch):
    memory = Memory()
    _run(tmp_path, monkeypatch, memory, {1: ("feed_1.csv", "a,b\n1,x\n")})
    assert _run(tmp_path, monkeypatch, memory, {2: ("feed_2.csv", "a,b,c\n1,x,z\n")}) == 0
    assert [c["name"] for c in memory.saved[2]["columns"]] == ["a", "b"]  # what was written
    raw = [f for f in (tmp_path / "lake" / "raw").rglob("*.parquet") if "feed_2" in str(f)]
    assert raw and "c" not in pq.read_table(raw[0]).column_names


def _raw_columns(tmp_path, name):
    files = [f for f in (tmp_path / "lake" / "raw").rglob("*.parquet") if name in str(f)]
    return pq.read_table(files[0]).column_names


def test_p5_9_removed_then_returning_column_is_written_again(tmp_path, monkeypatch):
    """Ratchet (C-4): an accepted removal keeps the column in the reference, so it is
    not `added` (and never written) when it comes back."""
    memory = Memory()
    config = {"schema_drift": {"on_removed": "warn"}}
    _run(tmp_path, monkeypatch, memory, {1: ("feed_1.csv", "a,b\n1,x\n")}, config)
    assert _run(tmp_path, monkeypatch, memory, {2: ("feed_2.csv", "a\n2\n")}, config) == 0
    assert [c["name"] for c in memory.saved[2]["columns"]] == ["a", "b"]  # b is still expected
    assert "b" not in _raw_columns(tmp_path, "feed_2")  # nothing to fill without columns_type
    assert _run(tmp_path, monkeypatch, memory, {3: ("feed_3.csv", "a,b\n3,z\n")}, config) == 0
    assert "b" in _raw_columns(tmp_path, "feed_3")
    assert memory.saved[3] == memory.saved[1]


def test_p5_9_widening_across_files_is_not_a_drift_and_moves_the_reference(tmp_path, monkeypatch):
    memory = Memory()
    _run(tmp_path, monkeypatch, memory, {1: ("feed_1.csv", "n\n1\n")})
    assert _run(tmp_path, monkeypatch, memory, {2: ("feed_2.csv", "n\n1.5\n")}) == 0
    assert memory.saved[2]["columns"] == [{"name": "n", "type": "double"}]
    assert _run(tmp_path, monkeypatch, memory, {3: ("feed_3.csv", "n\n2\n")}) == 0


def test_p5_9_a_default_config_reads_and_writes_an_added_column(tmp_path, monkeypatch, caplog):
    """The fallback configs lose nothing silently: the drift is logged, the column is written."""
    default = {
        "source": {
            "name": "default_csv",
            "format": "csv",
            "patterns": ["*.csv"],
            "engine": "polars",
        },
        "storage": {**STORAGE, "staging_path": None},
    }
    memory = Memory()
    for file_id, text in ((1, "a\n1\n"), (2, "a,c\n1,z\n")):
        assert (
            _run(
                tmp_path,
                monkeypatch,
                memory,
                {file_id: ("other.csv", text)},
                defaults={"csv": default},
            )
            == 0
        )
    assert "added [c]" in caplog.text
    assert "c" in _raw_columns(tmp_path, "other.csv")
    assert [c["name"] for c in memory.saved[2]["columns"]] == ["a", "c"]


def test_p5_9_ignore_policy_reports_nothing_but_still_drops_the_column(
    tmp_path, monkeypatch, caplog
):
    memory = Memory()
    config = {"schema_drift": {"on_added": "ignore"}}
    _run(tmp_path, monkeypatch, memory, {1: ("feed_1.csv", "a\n1\n")}, config)
    assert _run(tmp_path, monkeypatch, memory, {2: ("feed_2.csv", "a,c\n1,z\n")}, config) == 0
    assert "schema drift" not in caplog.text
    assert [c["name"] for c in memory.saved[2]["columns"]] == ["a"]


def test_p5_9_a_default_config_is_compared_to_the_same_file_only(tmp_path, monkeypatch):
    """`ingest__unmatched` reads unrelated files under one source name."""
    default = {
        "source": {
            "name": "default_csv",
            "format": "csv",
            "patterns": ["*.csv"],
            "engine": "polars",
        },
        "storage": STORAGE,
    }
    memory = Memory()
    _run(tmp_path, monkeypatch, memory, {1: ("other_1.csv", "a\n1\n")}, defaults={"csv": default})
    # `feed.yaml` (dedicated) does not match other_1.csv: the default does.
    assert memory.asked[2] is not None and memory.asked[2].endswith("other_1.csv")


def test_p5_9_observation_failure_never_blocks_the_file(tmp_path, monkeypatch, caplog):
    memory = Memory()
    with patch(
        "pipeline.engine.polars.engine.observe_file", side_effect=RuntimeError("cannot sample")
    ):
        assert _run(tmp_path, monkeypatch, memory, {1: ("feed_1.csv", "a\n1\n")}) == 0
    assert "schema not observed, drift not checked: cannot sample" in caplog.text
    assert memory.saved == {}


def test_p5_9_a_failure_that_is_not_deterministic_keeps_code_1(tmp_path, monkeypatch):
    """1 wins over 7 (D4): the broken file may be retried."""
    memory = Memory()
    _run(tmp_path, monkeypatch, memory, {1: ("feed_1.csv", "a,b\n1,x\n")})
    code = _run(
        tmp_path,
        monkeypatch,
        memory,
        {2: ("feed_2.csv", "a\n1\n"), 3: ("feed_3.csv", "a,b\n1,x\n")},
    )
    assert code == 7
    # The write of the second file fails for another reason: not deterministic.
    with patch(
        "pipeline.engine.polars.engine.PolarsEngine.write_lake", side_effect=OSError("disk full")
    ):
        code = _run(
            tmp_path,
            monkeypatch,
            memory,
            {4: ("feed_4.csv", "a\n1\n"), 5: ("feed_5.csv", "a,b\n1,x\n")},
        )
    assert code == 1


@pytest.mark.parametrize(
    ("failed", "quality", "drift", "expected"),
    [
        (0, 0, 0, 0),
        (1, 1, 0, 6),
        (1, 0, 1, 7),
        (3, 2, 1, 7),
        (3, 1, 1, 1),
        (2, 0, 1, 1),
        (1, 0, 0, 1),
    ],
)
def test_p5_9_final_exit_code_priority(failed, quality, drift, expected):
    assert (
        ingest.final_exit_code(
            failed=failed, deterministic_quality=quality, deterministic_drift=drift
        )
        == expected
    )


def test_p5_9_final_exit_code_refuses_inconsistent_counts():
    with pytest.raises(ValueError):
        ingest.final_exit_code(failed=1, deterministic_quality=1, deterministic_drift=1)


def test_p5_9_schema_json_round_trip_is_what_file_list_stores():
    schema = Schema.from_json({"columns": [{"name": "a", "type": "int"}]})
    assert schema.to_json() == {"columns": [{"name": "a", "type": "int"}]}


def test_p5_9_drift_recording_failure_makes_the_failure_not_deterministic(tmp_path, monkeypatch):
    memory = Memory()
    _run(tmp_path, monkeypatch, memory, {1: ("feed_1.csv", "a,b\n1,x\n")})
    with patch(
        "pipeline.engine.polars.engine.PolarsEngine.write_results", side_effect=OSError("disk full")
    ):
        code = _run(tmp_path, monkeypatch, memory, {2: ("feed_2.csv", "a\n1\n")})
    assert code == 1
    assert memory.messages[2] == "schema drift: removed [b] (drift not recorded: disk full)"
