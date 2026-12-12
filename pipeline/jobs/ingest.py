"""Engine-independent orchestration of the ingestion job (P5-6): reads
`file_list`, resolves the configs, drives an `Engine`, writes the statuses and
computes the exit code. The contract (zones, statuses, exit codes 0 to 7) is
described in `pipeline/jobs/read_files_job.py`, the Spark entry point.

Imports neither an engine nor Airflow.
"""

import argparse
import logging
import os
import sys
import threading
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any, NoReturn

from pipeline.config import ConfigError, SourceConfig, SourceRegistry
from pipeline.engine.base import Engine, Frame
from pipeline.quality.quarantine import quarantine_result
from pipeline.quality.results import (
    ERROR,
    QUARANTINE,
    WARN,
    CheckResult,
    QualityChecksError,
    QualityChecksFailed,
    blocking_failures,
    failure_summary,
    short_error,
)
from pipeline.schema.drift import (
    ReadPlan,
    SchemaDriftFailed,
    compare,
    drift_results,
    expected_from_columns_type,
    unjudged_types,
)
from pipeline.schema.model import Schema
from storage.lake_root import LakeRootError, resolve_lake_root
from utils.exit_codes import (
    EXIT_FILES_FAILED,
    EXIT_INVALID_CONFIG,
    EXIT_INVALID_RUN_ID,
    EXIT_NO_ROWS,
    EXIT_PARENT_GONE,
    EXIT_QUALITY_FAILED,
    EXIT_SCHEMA_DRIFT,
)
from utils.functions_utils import (
    list_file_from_db,
    load_reference_schema,
    save_observed_schema,
    update_file_status,
)

log = logging.getLogger(__name__)


def start_parent_watchdog(interval: float = 1.0) -> threading.Thread:
    """Exit the process with `EXIT_PARENT_GONE` as soon as its parent dies.

    P1-5 / C-1: in local/client mode `spark-submit` execs a JVM that starts
    this script as its child. When Airflow kills the task (timeout, "mark
    success/failed", dagrun_timeout...), `SparkSubmitHook.on_kill` sends
    SIGKILL to the spark-submit PID only: the JVM dies but this Python driver
    would keep running, re-parented, outside Airflow's control (pool slot
    released, `failed` written for the remaining files while a retry runs).

    A daemon thread records `os.getppid()` and checks every `interval`
    seconds that it has not changed: once the parent is gone the process is
    re-parented (to init or a subreaper) and its ppid changes for good. It
    then logs an error and calls `os._exit` (no cleanup, no `finally`, no
    status written to file_list: a retry of the run reprocesses every file
    of the run id idempotently, P1-3). Run directly from a shell, the parent
    is that shell: closing it stops the job the same way.
    """
    parent_pid = os.getppid()

    def _watch() -> None:
        while True:
            time.sleep(interval)
            if os.getppid() != parent_pid:
                try:
                    log.error(
                        "parent process (pid %d) is gone: spark-submit or the Airflow task "
                        "was killed (timeout?). Exiting with code %d without updating "
                        "file_list; a retry of the run reprocesses its files.",
                        parent_pid,
                        EXIT_PARENT_GONE,
                    )
                finally:
                    os._exit(EXIT_PARENT_GONE)

    thread = threading.Thread(target=_watch, name="parent-watchdog", daemon=True)
    thread.start()
    return thread


def write_to_lake(
    engine: Engine,
    data: Frame,
    config: SourceConfig,
    *,
    run_id: str,
    source_file: str,
    file_id: int,
    drift: Sequence[CheckResult] = (),
) -> dict[str, int]:
    """Write one file read to the raw zone, then to the staging zone if its
    source declares one, with the config's `storage.mode`. Returns the
    number of rows written per zone (`quality`: one row per check).

    `file_id` (file_list.id) is stored with the rows: it sorts the
    snapshots of a file across listings (see `latest_snapshot`).

    P2-3. First, when the source has a staging zone, the `quality/<table>`
    partition of this (run, file) is removed, whether the source declares
    `quality` or not (C-6): results of a previous attempt never outlive this
    one. Then, when the source declares `quality` (which requires a staging
    zone), the checks run on the data cleaned for staging and their results
    are recorded in `quality/<table>` (same partitioning), then:
    - a blocking check (severity `error`, status `fail` or `error`): the
      staging partition of this (run, file) is removed (a previous attempt
      may have written it), staging is not written, and `QualityChecksFailed`
      is raised (the caller marks the file `failed` with its summary). Raw
      stays written: the trace of the file received. If recording the
      results fails too, the summary is kept, with `results not recorded:
      <cause>`;
    - `warn` checks only (status `warn`, or `error` when they could not
      run): logged (ERROR level for `error`), recorded, staging written;
    - the engine itself raising (C-1): fail closed, the staging partition of
      this (run, file) is removed before `QualityChecksError` (short
      message) is raised.

    P5-9: `drift` (accepted schema drift, `pipeline/schema/drift.py`) is
    recorded in `quality/<table>` with the checks' results, one write for
    both (a second one would replace the first); without a `quality`
    section they are recorded alone. Without a staging zone they are only
    logged by the caller.

    P5-13: with a `quarantine` section, `data` was read with `flag_conversions`
    (the unconvertible values). The order is: raw (every row, the unconvertible
    values null as before), the rows with a value that does not convert are set
    aside (before the cleanup: a row whose columns all turned null would be
    dropped as empty, and two different texts that both turned null would be
    merged as duplicates, without a trace), cleanup, the checks of severity
    `quarantine` (on the cleaned rows) set their failing rows aside, the other
    checks run on the rows kept, the threshold (`quarantine.max_ratio`: above
    it a blocking result, as a failed check), then `quarantine/<table>` and
    staging. The quarantine partition of this (run, file) is removed first,
    like the quality results. Without a `quarantine` section nothing changes.

    Caching: the read is persisted (raw, then staging); the cleaned rows too
    when checks run. The read is released as soon as the checks have
    materialized the cleaned rows (C-10); everything is released at the end,
    error or not.

    Any write error propagates: the caller marks the file `failed`. When raw
    succeeded and staging failed, a retry rewrites raw idempotently; the
    quality results recorded by this attempt are removed then (no `pass`
    without data).
    """
    staging_target = config.staging_target
    partition = {
        "mode": config.storage.mode,
        "run_id": run_id,
        "source_file": source_file,
        "file_id": file_id,
    }
    quarantine = config.quarantine
    if staging_target is not None:
        engine.delete_partition(config.quality_zone_target, run_id=run_id, source_file=source_file)
        if quarantine is not None:
            engine.delete_partition(
                config.quarantine_target, run_id=run_id, source_file=source_file
            )
    persisted: list[Frame] = []
    if staging_target is not None:
        # Two writes from the same read: keep it rather than reading and
        # parsing the source file a second time.
        data = engine.persist(data)
        persisted.append(data)
    try:
        raw = engine.declared_columns(data) if quarantine is not None else data
        written = {"raw": engine.write_lake(raw, config.raw_target, **partition)}
        if staging_target is not None:
            converted = None
            if quarantine is not None:
                data, converted = engine.split_unconvertible(data)
            staged = engine.clean_for_staging(data)
            rejected = None
            if config.quality is not None or quarantine is not None:
                # The checks (one aggregation, one groupBy per `unique`) and
                # the staging write all read the cleaned rows: cleaned once.
                staged = engine.persist(staged)
                persisted.append(staged)
                staged, results, rejected = _check_and_quarantine(
                    engine, staged, converted, config, partition, staging_target
                )
                if quarantine is None:
                    # C-10: the checks' aggregation materialized `staged`; the
                    # read is no longer needed for the staging write. (The
                    # rows set aside are still read from it.)
                    engine.unpersist(persisted[0])
                written["quality"] = _record_results(
                    engine, config, partition, staging_target, [*drift, *results]
                )
            elif drift:
                written["quality"] = _record_results(
                    engine, config, partition, staging_target, list(drift)
                )
            try:
                if rejected is not None:
                    written["quarantine"] = engine.write_quarantine(
                        rejected, config.quarantine_target, **partition
                    )
                written["staging"] = engine.write_lake(staged, staging_target, **partition)
            except Exception:
                if config.quality is not None or drift or quarantine is not None:
                    _forget_results(engine, config, partition)
                raise
    finally:
        for frame in reversed(persisted):
            engine.unpersist(frame)
    return written


def _closed(engine: Engine, partition: dict, staging_target: str, action: Callable[[], Any]):
    """`action()` (an engine call on the cleaned rows), closed by default (C-1):
    if it raises, the staging partition of this (run, file) is removed before
    `QualityChecksError` is raised, with a one-line message."""
    try:
        return action()
    except Exception as exc:  # noqa: BLE001 - anything unexpected blocks staging
        message = f"quality checks could not run: {short_error(exc)}"
        try:
            removed = engine.delete_partition(
                staging_target,
                run_id=partition["run_id"],
                source_file=partition["source_file"],
            )
            outcome = ", previous staging partition removed" if removed else ""
        except Exception as delete_exc:  # noqa: BLE001
            message += f" (previous staging partition not removed: {short_error(delete_exc)})"
            outcome = ""
        log.error("%s: %s. Staging not written%s.", partition["source_file"], message, outcome)
        raise QualityChecksError(message) from exc


def _check_and_quarantine(
    engine: Engine,
    staged: Frame,
    converted: Frame | None,
    config: SourceConfig,
    partition: dict,
    staging_target: str,
) -> tuple[Frame, list[CheckResult], Frame | None]:
    """The checks of `config.quality` on the cleaned rows `staged`, and the
    quarantine (P5-13). Returns (the rows to write to staging, the results in
    declared order then the `quarantine` result, the rows set aside or None).

    The checks of severity `quarantine` run first, on every cleaned row, with the
    predicate that sets their failing rows aside (`Engine.split_failing`: the one
    `run_checks` counts). The other checks (`unique`, `row_count`, `error`/`warn`
    row checks) run on the rows kept: the file's constraints are those of what
    reaches staging. A `quarantine` check that cannot run is blocking (its rows
    could not be set aside): nothing is separated, the results record it.
    `converted`: the rows set aside for an unconvertible value."""
    checks = list(config.quality.checks) if config.quality is not None else []
    by_check = [i for i, check in enumerate(checks) if check.severity == "quarantine"]
    results: dict[int, CheckResult] = {}
    kept, by_checks, n_by_checks = staged, None, 0
    if by_check:
        selected = [checks[i] for i in by_check]
        found = _closed(
            engine, partition, staging_target, lambda: engine.run_checks(staged, selected)
        )
        results.update(zip(by_check, found, strict=True))
        if not any(r.status == ERROR for r in found):
            kept, by_checks = _closed(
                engine, partition, staging_target, lambda: engine.split_failing(staged, selected)
            )
            n_by_checks = _closed(
                engine, partition, staging_target, lambda: engine.count(by_checks)
            )
    others = [i for i in range(len(checks)) if i not in results]
    if others:
        selected = [checks[i] for i in others]
        found = _closed(
            engine, partition, staging_target, lambda: engine.run_checks(kept, selected)
        )
        results.update(zip(others, found, strict=True))
    ordered = [results[i] for i in sorted(results)]
    if config.quarantine is None:
        return kept, ordered, None

    n_converted = _closed(engine, partition, staging_target, lambda: engine.count(converted))
    total = _closed(engine, partition, staging_target, lambda: engine.count(staged)) + n_converted
    ordered.append(
        quarantine_result(
            config.quarantine.max_ratio,
            total=total,
            unconvertible=n_converted,
            by_checks=n_by_checks,
        )
    )
    frames = [f for f, n in ((converted, n_converted), (by_checks, n_by_checks)) if n]
    rejected = (
        _closed(engine, partition, staging_target, lambda: engine.union(frames)) if frames else None
    )
    return kept, ordered, rejected


def _record_results(
    engine: Engine,
    config: SourceConfig,
    partition: dict,
    staging_target: str,
    results: list,
) -> int:
    """Log and record the results; raise `QualityChecksFailed` (after
    removing this file's staging partition) on a blocking check. Returns
    the number of result rows written."""
    run_id, source_file = partition["run_id"], partition["source_file"]
    for result in results:
        if result.status == WARN:
            log.warning("quality warning on %s: %s: %s", source_file, result.name, result.message)
        elif result.status == QUARANTINE:
            log.warning("quarantine on %s: %s: %s", source_file, result.name, result.message)
        elif result.status == ERROR and not result.blocking:
            log.error(
                "quality check %s could not run on %s (severity warn, staging still written): %s",
                result.name,
                source_file,
                result.message,
            )

    failures = blocking_failures(results)
    notes: list[str] = []
    if failures:
        # First, the invariant that matters most: no stale staging partition
        # left as a valid state, even if recording the results fails next.
        try:
            removed = engine.delete_partition(
                staging_target, run_id=run_id, source_file=source_file
            )
        except Exception as exc:  # noqa: BLE001 - keep the quality summary
            notes.append(f"previous staging partition not removed: {short_error(exc)}")
            removed = False
        log.error(
            "%s: %s. Staging not written%s.",
            source_file,
            failure_summary(results),
            ", previous staging partition removed" if removed else "",
        )

    try:
        recorded = engine.write_results(
            results, config.quality_zone_target, source_name=config.source.name, **partition
        )
    except Exception as exc:
        if not failures:
            raise
        # C-6: the file fails on its checks; that summary stays the message.
        notes.append(f"results not recorded: {short_error(exc)}")
        raise QualityChecksFailed(results, notes=notes) from exc
    if failures:
        raise QualityChecksFailed(results, notes=notes)
    return recorded


def _forget_results(engine: Engine, config: SourceConfig, partition: dict) -> None:
    """Remove the results (and, P5-13, the quarantined rows) this attempt
    recorded when its staging write failed (C-6): no `pass` left without
    staging data. Best effort: the staging write error is the one that matters."""
    for target, what in (
        (config.quality_zone_target, "quality results"),
        (config.quarantine_target, "quarantined rows"),
    ):
        if target is None:
            continue
        try:
            engine.delete_partition(
                target, run_id=partition["run_id"], source_file=partition["source_file"]
            )
        except Exception as exc:  # noqa: BLE001
            log.error(
                "%s: staging write failed and its %s could not be removed: %s",
                partition["source_file"],
                what,
                short_error(exc),
            )


def final_exit_code(
    *, failed: int, deterministic_quality: int, deterministic_drift: int = 0
) -> int:
    """Exit code of a run that processed its files (P2-6, P5-9).

    `failed`: number of files marked `failed`; `deterministic_quality`: how
    many of them failed only on blocking quality checks with status `fail`
    (`QualityChecksFailed.deterministic`); `deterministic_drift`: how many on
    a blocking schema drift (`SchemaDriftFailed.deterministic`). 0 when
    nothing failed. When every failure is deterministic: `EXIT_SCHEMA_DRIFT`
    as soon as one file failed on drift (the config has to change first, D4),
    else `EXIT_QUALITY_FAILED`. `EXIT_FILES_FAILED` otherwise (one failure of
    another kind is enough: a retry must stay possible).
    """
    deterministic = deterministic_quality + deterministic_drift
    if min(failed, deterministic_quality, deterministic_drift) < 0 or deterministic > failed:
        raise ValueError(
            f"inconsistent failure counts: failed={failed}, "
            f"deterministic_quality={deterministic_quality}, "
            f"deterministic_drift={deterministic_drift}"
        )
    if failed == 0:
        return 0
    if deterministic == failed:
        return EXIT_SCHEMA_DRIFT if deterministic_drift else EXIT_QUALITY_FAILED
    return EXIT_FILES_FAILED


def check_schema_drift(
    engine: Engine,
    config: SourceConfig,
    file,
    partition: dict,
    *,
    default_config: bool,
) -> tuple[ReadPlan | None, dict | None, list[CheckResult]]:
    """P5-9: compare the file's schema to the expected one before reading it.

    Returns the read plan (None: read as usual), the schema to record in
    `file_list.observed_schema` once the file is processed (None: not
    observed) and the results of the accepted drift. Raises
    `SchemaDriftFailed` on a blocking drift, after recording its results and
    removing the (run, file) staging partition: nothing else is written.

    Expected schema: `reader.columns_type`, else the schema of the last
    `processed` file of the source (of the same file for a default config,
    which reads unrelated files, and which is read as is: an added column is
    written); none for the first file. A file that
    cannot be observed (non-local path, unreadable sample) is read as before,
    with a warning: the read gives its own error when the file is bad.
    """
    path = file["file_path"]
    try:
        observed = engine.observe_schema(path, config)
    except Exception as exc:  # noqa: BLE001 - the read reports a bad file itself
        log.warning("%s: schema not observed, drift not checked: %s", path, short_error(exc))
        return None, None, []
    if observed is None:
        return None, None, []
    if config.reader.columns_type:
        expected = expected_from_columns_type(config.reader.columns_type)
    else:
        reference = load_reference_schema(
            file.get("source_name") or config.source.name,
            exclude_id=file["id"],
            file_path=path if default_config else None,
        )
        if reference is None:  # the first file of a source is the reference
            return None, observed.to_json(), []
        expected = Schema.from_json(reference)
    typed = bool(config.reader.columns_type)
    report = compare(
        expected,
        observed,
        config.schema_drift,
        typed=typed,
        unjudged=unjudged_types(config),
        # A default config writes raw only and loses nothing silently: it is read as is.
        write_added=default_config and not typed,
    )
    results = drift_results(report)
    if report.reported and not report.blocking and config.staging_target is None:
        log.warning("%s: %s", path, report.message)  # no quality/<table> to hold it
    if report.blocking:
        notes: list[str] = []
        _record_drift_failure(engine, config, partition, results, notes)
        log.error("%s: %s. Nothing written.", path, report.message)
        raise SchemaDriftFailed(report, notes=notes)
    return report.plan, report.written.to_json(), results


def _record_drift_failure(
    engine: Engine, config: SourceConfig, partition: dict, results: list[CheckResult], notes: list
) -> None:
    """The (run, file) staging partition of a previous attempt is removed (the
    file is `failed`, as for a blocking quality check) and the drift is
    recorded in `quality/<table>`; raw is left alone. Failures go to `notes`."""
    target = config.quality_zone_target
    if target is None:
        return
    try:
        engine.delete_partition(
            config.staging_target, run_id=partition["run_id"], source_file=partition["source_file"]
        )
        engine.delete_partition(
            target, run_id=partition["run_id"], source_file=partition["source_file"]
        )
        if config.quarantine_target is not None:
            engine.delete_partition(
                config.quarantine_target,
                run_id=partition["run_id"],
                source_file=partition["source_file"],
            )
        engine.write_results(results, target, source_name=config.source.name, **partition)
    except Exception as exc:  # noqa: BLE001 - the drift message stays the file's error
        notes.append(f"drift not recorded: {short_error(exc)}")


def _fail_all(file_list, error_message: str) -> None:
    for file in file_list:
        update_file_status(file["id"], "failed", error_message=error_message)


def run(
    run_id: str,
    source_name: str | None = None,
    *,
    config_root: Path,
    create_engine: Callable[[SourceRegistry, str], Engine],
) -> NoReturn:
    """Process the files of `run_id` and exit with the job's code (module
    docstring). `create_engine(registry, lake_root)` is only called once the
    rows, the configs and the lake root are valid: it starts the engine."""
    if run_id is None or run_id == "" or run_id == "None":
        log.error(
            "Missing or invalid run_id (%r): refusing to query file_list without a run_id "
            "to scope to (idempotence, P1-3). Pass a real --run-id.",
            run_id,
        )
        sys.exit(EXIT_INVALID_RUN_ID)

    file_list = list_file_from_db(run_id, source_name=source_name)
    if not file_list:
        # P1-4 / C-3: a source run that emitted the `file_list` asset always
        # has at least one row (empty listings and "every file vanished" both
        # skip the insertion task, so no event). Zero rows is an anomaly
        # (typo in a manual run_id, purged rows...), not a green no-op.
        log.error(
            "no file_list rows for run_id=%r (source %r): typo in the run_id or purged data? "
            "Nothing was processed.",
            run_id,
            source_name,
        )
        sys.exit(EXIT_NO_ROWS)

    # P2-1 / C-2: load and validate every reading config before starting
    # Spark. An invalid config is a deterministic error for the whole run, not
    # a file error: mark every row `failed` with it and exit with a dedicated
    # code, instead of leaving them `pending` behind an uncaught exception.
    try:
        registry = SourceRegistry.from_directory(config_root)
    except ConfigError as exc:
        error_message = f"invalid reading config: {exc}"
        log.error(
            "%s\nNo file of run_id=%r was read; every row is marked failed.", error_message, run_id
        )
        _fail_all(file_list, error_message)
        sys.exit(EXIT_INVALID_CONFIG)

    # P2-2: where to write, resolved before Spark too (deterministic error).
    try:
        lake_root = resolve_lake_root()
    except LakeRootError as exc:
        error_message = f"invalid lake root: {exc}"
        log.error(
            "%s\nNo file of run_id=%r was read; every row is marked failed.", error_message, run_id
        )
        _fail_all(file_list, error_message)
        sys.exit(EXIT_INVALID_CONFIG)
    log.info("Writing to lake root %s", lake_root)

    # P2-2: partitions are keyed by (run id, file name). Two files of the run
    # with the same name (two source directories) would overwrite each other:
    # refuse them rather than keep one silently.
    paths_by_name: dict[str, list[str]] = {}
    for file in file_list:
        paths_by_name.setdefault(_source_file_name(file["file_path"]), []).append(file["file_path"])

    engine = create_engine(registry, lake_root)
    try:
        # P2-3 / C-8: Python validated the regexes at load, but some it
        # accepts are refused by Java (`a{`), which `rlike` uses: compile
        # them all now, before the first file, as part of the config.
        regex_problems = engine.config_problems(registry)
        if regex_problems:
            error_message = "invalid reading config: " + "\n".join(regex_problems)
            log.error(
                "%s\nNo file of run_id=%r was read; every row is marked failed.",
                error_message,
                run_id,
            )
            _fail_all(file_list, error_message)
            sys.exit(EXIT_INVALID_CONFIG)

        success_count = 0
        fail_count = 0
        # P2-6: failures a retry cannot change (blocking checks, status fail).
        quality_fail_count = 0
        # P5-9: failures of a blocking schema drift (also deterministic).
        drift_fail_count = 0
        default_configs = {id(item.config) for item in registry.defaults}
        for file in file_list:
            file_id = file["id"]
            file_path = file["file_path"]
            source_file = _source_file_name(file_path)
            if len(paths_by_name[source_file]) > 1:
                error_message = (
                    f"file name {source_file!r} listed {len(paths_by_name[source_file])} times in "
                    f"run_id={run_id!r} ({', '.join(paths_by_name[source_file])}): their lake "
                    "partitions (lake_run_id, lake_source_file) would overwrite each other"
                )
                log.error(error_message)
                update_file_status(file_id, "failed", error_message=error_message)
                fail_count += 1
                continue
            try:
                # C-8: resolved once, used for the read and for the writes.
                config = engine.get_config(file_path)
                plan, observed_schema, drift = check_schema_drift(
                    engine,
                    config,
                    file,
                    {
                        "mode": config.storage.mode,
                        "run_id": run_id,
                        "source_file": source_file,
                        "file_id": file_id,
                    },
                    default_config=id(config) in default_configs,
                )
                # P5-13: with a `quarantine` section the read flags the values that do not convert.
                flags = {"flag_conversions": True} if config.quarantine is not None else {}
                content = (
                    engine.read(file_path, config, **flags)
                    if plan is None
                    else engine.read(file_path, config, plan, **flags)
                )
                # C-5: a row left `processed` by a previous attempt must not
                # stay so while its partitions are being replaced.
                update_file_status(file_id, "pending", error_message=None)
                written = write_to_lake(
                    engine,
                    content,
                    config,
                    run_id=run_id,
                    source_file=source_file,
                    file_id=file_id,
                    drift=drift,
                )
                log.info(
                    "%s (id=%s): %s",
                    file_path,
                    file_id,
                    ", ".join(f"{zone}={rows} rows" for zone, rows in written.items()),
                )
                if observed_schema is not None:
                    save_observed_schema(file_id, observed_schema)
                update_file_status(file_id, "processed")
                success_count += 1
            except SchemaDriftFailed as e:
                # Already logged by check_schema_drift, with what was recorded.
                update_file_status(file_id, "failed", error_message=str(e))
                fail_count += 1
                if e.deterministic:
                    drift_fail_count += 1
            except (QualityChecksFailed, QualityChecksError) as e:
                # Already logged by write_to_lake, with the staging outcome.
                update_file_status(file_id, "failed", error_message=str(e))
                fail_count += 1
                if isinstance(e, QualityChecksFailed) and e.deterministic:
                    quality_fail_count += 1
            except Exception as e:
                log.error("Error processing %s: %s", file_path, e)
                update_file_status(file_id, "failed", error_message=str(e))
                fail_count += 1
    finally:
        engine.close()

    log.info("%d/%d files processed successfully.", success_count, len(file_list))
    code = final_exit_code(
        failed=fail_count,
        deterministic_quality=quality_fail_count,
        deterministic_drift=drift_fail_count,
    )
    if code == EXIT_SCHEMA_DRIFT:
        log.error(
            "%d file(s) failed, %d of them on a blocking schema drift, the others on blocking "
            "quality checks: exit code %d (deterministic, not retried by the ingest DAG). "
            "Fix the config (schema_drift, columns_type) or the file, then Clear the read task.",
            fail_count,
            drift_fail_count,
            code,
        )
    elif code == EXIT_QUALITY_FAILED:
        log.error(
            "%d file(s) failed, all on blocking quality checks only: exit code %d "
            "(deterministic, not retried by the ingest DAG). Fix the data or the checks, "
            "then re-run the run id.",
            fail_count,
            code,
        )
    elif code == EXIT_FILES_FAILED and quality_fail_count + drift_fail_count:
        log.error(
            "%d file(s) failed, %d of them on quality checks or schema drift only: exit code "
            "%d (retryable, the other failures may be transient).",
            fail_count,
            quality_fail_count + drift_fail_count,
            code,
        )
    sys.exit(code)


def _source_file_name(file_path: str) -> str:
    """`lake_source_file` partition value: the file name, as the reading
    config matching uses it (`SourceRegistry.match`)."""
    return os.path.basename(str(file_path).rstrip("/\\"))


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the job's command line (`sys.argv[1:]` when `argv` is None).

    The ingest DAG passes the run id as a single `--run-id=<value>` argument,
    so a run id starting with `-` is not mistaken for an option (P1-4 / C-4).
    """
    parser = argparse.ArgumentParser(
        description="Read files listed in the DB for a given Airflow run_id."
    )
    parser.add_argument(
        "--run-id", required=True, help="dag_run_id of the ingest__<source> run to process."
    )
    parser.add_argument(
        "--source-name",
        default=None,
        help="Only the file_list rows of this source (P5-3): the run ids of two source DAGs can "
        "be equal. Without it, every row of the run id (make spark-job).",
    )
    return parser.parse_args(argv)
