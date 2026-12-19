"""The `explain_drift` task of a source DAG (P5-10). Airflow is imported inside the
function: the DAG factory imports this module at parse time. It never fails a run."""

import logging
import os
from pathlib import Path
from urllib.parse import urlsplit

log = logging.getLogger(__name__)

REPORTS_ZONE = "drift_reports"


def read_drifts(lake_root: str, quality_target: str, run_id: str) -> dict[str, list[dict]]:
    """The `schema_drift` rows that `run_id` recorded in `quality/<table>`, by file."""
    import json

    import pyarrow as pa
    import pyarrow.dataset as ds

    from storage.lake_layout import RUN_ID_COLUMN, SOURCE_FILE_COLUMN, table_location

    table = table_location(urlsplit(lake_root).path, quality_target)
    if not Path(table).is_dir():
        return {}
    partitioning = ds.partitioning(
        pa.schema([(RUN_ID_COLUMN, pa.string()), (SOURCE_FILE_COLUMN, pa.string())]),
        flavor="hive",
    )
    dataset = ds.dataset(table, format="parquet", partitioning=partitioning)
    rows = dataset.to_table(
        columns=[SOURCE_FILE_COLUMN, "message"],
        filter=(ds.field(RUN_ID_COLUMN) == run_id) & (ds.field("check_type") == "schema_drift"),
    ).to_pylist()
    found: dict[str, list[dict]] = {}
    for row in rows:
        found.setdefault(row[SOURCE_FILE_COLUMN], []).append(json.loads(row["message"]))
    return found


def explain_drifts(config, run_id: str) -> int:
    """Write one report per file of this run that has a recorded drift; returns how
    many. Skipped when nothing drifted. Any other problem is a warning."""
    from airflow.sdk.exceptions import AirflowSkipException

    from pipeline.schema.explain import ask_llm, drift_payload, render_report
    from storage.lake_layout import partition_path, table_location
    from storage.lake_root import resolve_lake_root

    lake_root = resolve_lake_root()
    written = 0
    try:
        parts = urlsplit(lake_root)
        if parts.scheme not in ("", "file") or parts.netloc:
            raise RuntimeError(f"lac {lake_root!r} : les rapports s'écrivent dans un lac local")
        drifts = read_drifts(lake_root, config.quality_zone_target, run_id)
        llm = config.llm
        key = os.environ.get(llm.api_key_env) if llm.api_key_env else None
        if llm.api_key_env and not key:
            log.warning("variable %s absente du worker : appel sans clé d'API", llm.api_key_env)
        for file, items in sorted(drifts.items()):
            try:
                payload = drift_payload(config.source.name, config.reader.columns_type, items)
                answer = ask_llm(llm, payload, key)
                report = render_report(config.source.name, file, run_id, llm.model, answer)
                target = Path(
                    partition_path(
                        table_location(parts.path, f"{REPORTS_ZONE}/{config.table}"), run_id, file
                    )[1]
                )
                target.mkdir(parents=True, exist_ok=True)
                (target / "report.md").write_text(report, encoding="utf-8")
                log.info("rapport de dérive de %s :\n%s", file, report)
                written += 1
            except Exception as exc:  # noqa: BLE001 - jamais bloquant, par contrat
                log.warning("explication de la dérive de %s impossible : %s", file, exc)
    except Exception as exc:  # noqa: BLE001
        log.warning("explication des dérives impossible : %s", exc)
        return 0
    if not drifts:
        raise AirflowSkipException("aucune dérive consignée pour ce run")
    return written
