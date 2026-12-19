"""Export du staging vers Postgres (P5-11), sans Airflow ni moteur : pyarrow lit
les partitions, psycopg (3) écrit par COPY dans une seule transaction.

Les lignes d'un fichier sont celles de son dernier traitement réussi (`file_list`) :
une partition absente veut dire zéro ligne. Idempotent : une relance donne le même état.
"""

from collections.abc import Mapping, Sequence
from pathlib import Path
from urllib.parse import urlsplit

import pyarrow.parquet as pq
from psycopg import sql

from pipeline.config.types import resolve_column_type
from storage.lake_layout import FILE_ID_COLUMN, SOURCE_FILE_COLUMN, partition_path, table_location

# Type Postgres (tel que `information_schema` le nomme) par type DuckDB de la table neutre.
_PG_TYPES = {
    "VARCHAR": "text",
    "INTEGER": "integer",
    "BIGINT": "bigint",
    "FLOAT": "real",
    "DOUBLE": "double precision",
    "BOOLEAN": "boolean",
    "DATE": "date",
    "TIMESTAMP": "timestamp without time zone",
}


class ExportError(ValueError):
    """L'export ne peut pas se faire sans perdre ou mélanger des données."""


def read_current_rows(
    lake_root: str, target: str, columns: Sequence[str], files: Sequence[tuple[str, int, str]]
) -> list[tuple]:
    """Les lignes de staging de `files` (nom, file_list.id, run id), chacune suivie
    de son fichier source et de son `lake_file_id`."""
    parts = urlsplit(lake_root)
    if parts.scheme not in ("", "file") or parts.netloc:
        # shortcut: lac local seulement, comme le writer Polars (backlog P3-2).
        raise ExportError(f"lac {lake_root!r} : l'export lit un lac local")
    table = table_location(parts.path, target)
    if not Path(table).is_dir():  # un LAKE_ROOT faux viderait la table exportée
        raise ExportError(f"table de staging absente : {table} (LAKE_ROOT ?)")
    rows: list[tuple] = []
    for name, file_id, run_id in files:
        partition = Path(partition_path(table, run_id, name)[1])
        for path in sorted(partition.glob("*.parquet")):
            data = pq.ParquetFile(path, coerce_int96_timestamp_unit="us").read()
            ids = set(data.column(FILE_ID_COLUMN).to_pylist())
            if ids - {file_id}:
                raise ExportError(f"{path} : lake_file_id {ids} au lieu de {file_id}")
            values = [data.column(c).to_pylist() for c in columns]
            rows.extend((*row, name, file_id) for row in zip(*values, strict=True))
    return rows


def export_table(
    conn,
    export,
    columns_type: Mapping[str, str],
    source_files: Sequence[str],
    rows: Sequence[tuple],
) -> None:
    """Écrit `rows` dans `export.table` par une connexion psycopg, tout ou rien."""
    schema, _, name = export.table.rpartition(".")
    table = sql.Identifier(*((schema, name) if schema else (name,)))
    expected = {c: _PG_TYPES[resolve_column_type(t).duckdb] for c, t in columns_type.items()}
    expected |= {SOURCE_FILE_COLUMN: "text", FILE_ID_COLUMN: "bigint"}
    with conn.transaction(), conn.cursor() as cursor:
        # Deux DAGs peuvent partager une table : un export à la fois.
        cursor.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (export.table,))
        _ensure_table(cursor, table, schema, name, expected, export.keys)
        if export.mode == "snapshot":
            cursor.execute(
                sql.SQL("DELETE FROM {} WHERE {} = ANY(%s)").format(
                    table, sql.Identifier(SOURCE_FILE_COLUMN)
                ),
                (list(source_files),),
            )
            _copy(cursor, table, expected, rows)
        else:
            _upsert(cursor, table, expected, export.keys, rows)
    conn.commit()


def _identifiers(names) -> sql.Composable:
    return sql.SQL(", ").join(map(sql.Identifier, names))


def _ensure_table(cursor, table, schema, name, expected, keys) -> None:
    definitions = [
        sql.SQL("{} {}").format(sql.Identifier(column), sql.SQL(kind))
        for column, kind in expected.items()
    ]
    if keys:
        definitions.append(sql.SQL("UNIQUE ({})").format(_identifiers(keys)))
    cursor.execute(
        sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(table, sql.SQL(", ").join(definitions))
    )
    cursor.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = COALESCE(%s, current_schema()) AND table_name = %s",
        (schema or None, name),
    )
    found = dict(cursor.fetchall())
    if found != expected:
        raise ExportError(
            f"la table {name!r} existe avec d'autres colonnes : attendu {expected}, "
            f"trouvé {found}. Aucune migration automatique : adapter ou supprimer la table."
        )


def _copy(cursor, table, columns, rows) -> None:
    statement = sql.SQL("COPY {} ({}) FROM STDIN").format(table, _identifiers(columns))
    with cursor.copy(statement) as copy:
        for row in rows:
            copy.write_row(row)


def _upsert(cursor, table, columns, keys, rows) -> None:
    staged = sql.Identifier("_export")
    cursor.execute(sql.SQL("CREATE TEMP TABLE {} (LIKE {}) ON COMMIT DROP").format(staged, table))
    _copy(cursor, staged, columns, rows)
    key_list = _identifiers(keys)
    null_key = sql.SQL(" OR ").join(sql.SQL("{} IS NULL").format(sql.Identifier(k)) for k in keys)
    cursor.execute(sql.SQL("SELECT count(*) FROM {} WHERE {}").format(staged, null_key))
    if nulls := cursor.fetchone()[0]:
        raise ExportError(f"{nulls} ligne(s) sans valeur de clé {keys} : upsert impossible")
    cursor.execute(
        sql.SQL(
            "SELECT count(*) FROM (SELECT 1 FROM {} GROUP BY {}, {} HAVING count(*) > 1) d"
        ).format(staged, key_list, sql.Identifier(SOURCE_FILE_COLUMN))
    )
    if duplicated := cursor.fetchone()[0]:
        raise ExportError(f"{duplicated} clé(s) {keys} en double dans un même fichier")
    updates = sql.SQL(", ").join(
        sql.SQL("{0} = EXCLUDED.{0}").format(sql.Identifier(c)) for c in columns if c not in keys
    )
    # Entre fichiers, la clé la plus récente gagne ; un ancien fichier rejoué ne recule rien.
    cursor.execute(
        sql.SQL(
            "INSERT INTO {table} AS target ({columns}) "
            "SELECT DISTINCT ON ({keys}) {columns} FROM {staged} ORDER BY {keys}, {file_id} DESC "
            "ON CONFLICT ({keys}) DO UPDATE SET {updates} "
            "WHERE target.{file_id} <= EXCLUDED.{file_id}"
        ).format(
            table=table,
            staged=staged,
            columns=_identifiers(columns),
            keys=key_list,
            updates=updates,
            file_id=sql.Identifier(FILE_ID_COLUMN),
        )
    )
