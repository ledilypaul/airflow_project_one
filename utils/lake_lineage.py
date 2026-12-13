"""Nom OpenLineage d'une table du lake, tel que le listener Spark le donne
(P2-5), partagé par `transform_dag` et la tâche Polars (P5-8)."""

from typing import Any
from urllib.parse import urlsplit


def output_targets(config: Any) -> list[str]:
    """Les tables du lake que le job écrit pour un fichier de cette source
    (`SourceConfig`), relatives à `LAKE_ROOT` : raw, puis staging, résultats des
    contrôles et lignes écartées (P5-13) quand la source les a. Une seule liste pour
    les deux moteurs : le listener du job Spark nomme ces tables par leur chemin,
    la tâche Polars les déclare avec `spark_dataset` (même nom : `file` + le chemin)."""
    targets = [
        config.raw_target,
        config.staging_target,
        # La quarantaine consigne son résultat dans quality/, section `quality` ou non.
        config.quality_zone_target if config.quarantine is not None else config.quality_target,
        config.quarantine_target,
    ]
    return [target for target in targets if target is not None]


_OBJECT_STORES = (("s3", "s3"), ("gs", "gs"), ("abfs", "abfss"), ("wasb", "wasbs"))


def spark_dataset(location: str) -> tuple[str, str]:
    """OpenLineage (namespace, name) the Spark listener gives the directory
    `location`, as FilesystemDatasetUtils.fromLocation (openlineage-spark
    1.55.0) does, checked against it through py4j:

    - path or `file:` URI: `file` + the path (no resolution here: the
      caller resolves the lake root only, like the job);
    - object store (`s3*`, `gs`, `abfs*`, `wasb*`): `<canonical
      scheme>://<authority>` + the path without its leading slashes;
    - any other scheme (`hdfs`, `dbfs`, `gcs`...): `<scheme>://<authority>`
      (or `<scheme>` without authority) + the path, leading slash kept.
    Trailing slashes are removed, an empty path is `/`.
    """
    parts = urlsplit(location)
    scheme = parts.scheme.lower()
    if not scheme or len(scheme) == 1 or scheme == "file":  # path, Windows drive, file:
        path = parts.path if scheme == "file" else location
        return "file", path.rstrip("/") or "/"
    for prefix, canonical in _OBJECT_STORES:
        if scheme.startswith(prefix):
            name = parts.path.strip("/") or "/"
            return f"{canonical}://{parts.netloc}", name
    namespace = f"{scheme}://{parts.netloc}" if parts.netloc else scheme
    return namespace, parts.path.rstrip("/") or "/"
