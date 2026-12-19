"""The `export_postgres` task of a source DAG (P5-11). Airflow is imported inside the
function: the DAG factory imports this module at parse time."""

import logging

log = logging.getLogger(__name__)


def run_exports(config, run_id: str) -> int:
    """Export the current rows of the files this run processed to every `exports`
    table of `config`; returns the number of rows read from the lake. Skipped when
    no file was processed."""
    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from airflow.sdk.exceptions import AirflowSkipException

    from pipeline.export.postgres import export_table, read_current_rows
    from storage.lake_root import resolve_lake_root
    from utils.file_list_lineage import report_export_lineage
    from utils.functions_utils import current_processed_files

    files = current_processed_files(run_id, config.source.name)
    if not files:
        raise AirflowSkipException("no file processed by this run: nothing to export")
    columns = config.reader.columns_type
    rows = read_current_rows(resolve_lake_root(), config.staging_target, list(columns), files)
    for export in config.exports:
        hook = PostgresHook(postgres_conn_id=export.connection_id)
        conn = hook.get_conn()
        try:
            export_table(conn, export, columns, [name for name, _, _ in files], rows)
        finally:
            conn.close()
        report_export_lineage(hook, export.table)
        log.info("%d row(s) of %d file(s) exported to %s", len(rows), len(files), export.table)
    return len(rows)
