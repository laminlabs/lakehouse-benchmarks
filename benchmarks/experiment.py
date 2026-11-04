"""Create or update the record page for an experiment folder.

An experiment is a folder with a README and run.py. README
frontmatter supplies the description. The README body is the notes. Load
Benchmarks is the parent type. The experiment record is a page under that
parent. Its runs
child is the record frame for benchmark runs. Its analysis child is the
record frame for analysis records, which link the artifacts they produced.
"""

from __future__ import annotations

import argparse
import sys
from datetime import UTC, datetime
from pathlib import Path

import yaml

_ROOT = Path(__file__).resolve().parents[1]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import lamindb as ln
from lamindb_setup.core.hashing import hash_string

from benchmarks.config import (
    BENCHMARK_INSTANCE,
    BENCHMARK_INSTANCE_ENV,
    instance_from_env,
    read_config,
    resolve_parameters,
    run_name,
)

LOAD_BENCHMARKS = "Load Benchmarks"
RUNS_TYPE = "runs"
ANALYSIS_TYPE = "analysis"
RUN_INDEX = "name"
RUN_UID = "run_uid"
ANALYSIS_INDEX = "analysis_uid"
README = "README.md"
RUN_SCRIPT = "run.py"
OBSERVATIONS_TYPE = "observations"
# name, stored dtype, constructor dtype, description
RUN_FEATURES = (
    (
        "started_at",
        "datetime",
        datetime,
        "Start time of the benchmark run.",
    ),
    ("succeeded", "bool", bool, "Whether the benchmark run exited zero."),
    ("environment", "str", str, "Execution environment: local or modal."),
    (
        "artifact",
        "list[cat[Artifact]]",
        list[ln.Artifact],
        "Measurement artifacts linked from the benchmark run.",
    ),
)
# Runner metadata, not experiment parameters. Kept out of the run sheet even
# if an older config still contains them.
EXCLUDED_COLUMN_KEYS = {
    "name",
    "experiment",
    "experiment_script",
    "setup_script",
    "instance",
    "load_instance",
    "failed",
}
RESERVED_CONFIG_KEYS = {
    RUN_UID,
    OBSERVATIONS_TYPE,
    *(name for name, *_rest in RUN_FEATURES),
}


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Create or update the experiment record for a folder."
    )
    parser.add_argument(
        "experiment",
        help="Path to an experiment folder with a README and run.py.",
    )
    return parser.parse_args(argv)


def experiment_path(raw: str) -> Path:
    path = Path(raw)
    if not path.is_absolute():
        path = Path.cwd() / path
    path = path.resolve()
    if not path.is_dir():
        sys.exit(f"experiment folder not found: {path}")
    required = (README, RUN_SCRIPT)
    missing = [name for name in required if not (path / name).is_file()]
    if missing:
        sys.exit(f"experiment folder is missing {', '.join(missing)}: {path}")
    return path


def relative_reference(path: Path) -> str:
    try:
        return path.relative_to(Path.cwd().resolve()).as_posix()
    except ValueError:
        return path.as_posix()


def record_by_name(
    name: str, *, type_record: ln.Record | None = None
) -> ln.Record | None:
    query = ln.Record.filter(name=name)
    if type_record is not None:
        query = query.filter(type=type_record)
    matches = query.to_list()
    if not matches:
        return None
    if len(matches) > 1:
        sys.exit(f"multiple records named {name!r}")
    return matches[0]


def ensure_type(name: str, *, type_record: ln.Record | None = None) -> ln.Record:
    record = record_by_name(name, type_record=type_record)
    if record is None:
        return ln.Record(name=name, is_type=True, type=type_record).save()
    if not record.is_type:
        sys.exit(f"{name!r} exists but is not a record type")
    if type_record is not None and record.type != type_record:
        record.type = type_record
        record.save()
    return record


def set_notes(record: ln.Record, content: str | None) -> None:
    """Overwrite the record readme. Re-runs do not add another version."""
    content = content or ""
    block = record.ablocks.filter(kind="readme", is_latest=True).one_or_none()
    if block is None:
        if not content:
            return
        block = ln.models.RecordBlock(
            record=record, content=content, kind="readme"
        ).save()
    if block.content == content:
        return
    block.content = content
    block.hash = hash_string(content) if content else None
    block.save()


def feature_dtype(value: object) -> str:
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "float"
    if isinstance(value, str):
        return "str"
    if isinstance(value, list):
        if not value:
            return "list[str]"
        kinds = {feature_dtype(item) for item in value}
        if len(kinds) != 1:
            raise ValueError("Feature lists must contain values of one type")
        return f"list[{kinds.pop()}]"
    if isinstance(value, dict):
        return "dict"
    raise ValueError(f"Unsupported config or manifest feature value: {value!r}")


def config_columns(params: dict) -> dict[str, object]:
    """Experiment parameters that become columns on each run record."""
    run_name(params, default="unnamed")
    columns = {}
    for key, value in params.items():
        if not isinstance(key, str) or not key.strip():
            sys.exit(f"config key must be a non-empty string, got {key!r}")
        if key in RESERVED_CONFIG_KEYS:
            sys.exit(f"config key {key!r} is reserved")
        if key in EXCLUDED_COLUMN_KEYS:
            continue
        if len(key) > 150:
            sys.exit(f"config key is too long: {key!r}")
        if value is None:
            continue
        feature_dtype(value)
        columns[key] = value
    if not columns:
        sys.exit("config has no values to record as columns")
    return columns


_PY_DTYPES = {"bool": bool, "int": int, "float": float, "str": str}


def ensure_feature(name: str, dtype: str) -> ln.Feature:
    # Lists may share a display name with historical scalar parameters. Scope
    # these features by dtype rather than changing the global scalar feature.
    kind = (
        ensure_feature_type(f"Benchmark {dtype} parameters")
        if dtype.startswith("list[") or dtype == "dict"
        else None
    )
    feature = ln.Feature.filter(name=name, type=kind, is_type=False).one_or_none()
    if feature is None:
        return ln.Feature(name=name, dtype=dtype, type=kind).save()
    if feature.dtype_as_str != dtype:
        raise ValueError(
            f"Feature {name!r} has dtype {feature.dtype_as_str}, expected {dtype}"
        )
    return feature


def ensure_described_feature(
    name: str, dtype_str: str, dtype: object, description: str
) -> ln.Feature:
    feature = ln.Feature.filter(
        name=name, description=description, is_type=False
    ).one_or_none()
    if feature is None:
        if ln.Feature.filter(name=name, is_type=False).exists():
            sys.exit(f"feature {name!r} exists with a different description")
        return ln.Feature(name=name, dtype=dtype, description=description).save()
    if feature.dtype_as_str != dtype_str:
        sys.exit(f"feature {name!r} has dtype {feature.dtype_as_str}, not {dtype_str}")
    return feature


def run_metadata_features() -> dict[str, ln.Feature]:
    return {
        name: ensure_described_feature(name, dtype_str, dtype, description)
        for name, dtype_str, dtype, description in RUN_FEATURES
    }


def naive_utc(value: datetime) -> datetime:
    """Store sheet timestamps as naive UTC for Hub datetime rendering."""
    if value.tzinfo is not None:
        return value.astimezone(UTC).replace(tzinfo=None)
    return value


def ensure_feature_type(name: str) -> ln.Feature:
    matches = ln.Feature.filter(name=name, is_type=True).to_list()
    if len(matches) > 1:
        sys.exit(f"multiple feature types named {name!r}")
    if matches:
        return matches[0]
    return ln.Feature(name=name, is_type=True).save()


def ensure_private_index(
    frame: ln.Record,
    *,
    experiment_name: str,
    feature_name: str,
    description: str,
    extra_key: str,
) -> ln.Feature:
    """One index feature per experiment, so sheets with the same columns do not share a schema.

    Feature identity is the name within a type. Creating another feature with the
    same name and no type returns the existing one and overwrites its description.
    The type keeps this experiment's index from colliding with another experiment.
    """
    extra = dict(frame.extra_data or {})
    stored = extra.get(extra_key)
    if isinstance(stored, str):
        feature = ln.Feature.filter(uid=stored).one_or_none()
        if feature is not None and feature.description == description:
            if feature.dtype_as_str != "str":
                sys.exit(f"index feature {feature.uid} is not a string")
            return feature
    feature_type = ensure_feature_type(f"{experiment_name} indexes")
    feature = ln.Feature.filter(
        name=feature_name, type=feature_type, is_type=False
    ).one_or_none()
    if feature is None:
        feature = ln.Feature(
            name=feature_name,
            dtype=str,
            description=description,
            type=feature_type,
        ).save()
    elif feature.dtype_as_str != "str":
        sys.exit(f"index feature {feature.uid} is not a string")
    extra[extra_key] = feature.uid
    frame.extra_data = extra
    frame.save()
    return feature


def ensure_run_index(frame: ln.Record, experiment_name: str) -> ln.Feature:
    """One index feature per experiment, so run sheets do not share a schema."""
    return ensure_private_index(
        frame,
        experiment_name=experiment_name,
        feature_name=RUN_INDEX,
        description=f"Run name for {experiment_name}.",
        extra_key="run_name_feature_uid",
    )


def run_uid_of(record: ln.Record) -> str:
    """Resolve execution identity independently of the record's display name."""
    if record.run_id is not None:
        return record.run.uid
    value = record.features.get_values().get(RUN_UID)
    if isinstance(value, str) and value:
        return value
    sys.exit(f"benchmark record {record.uid} has no run uid")


def _migrate_run_name_index(frame: ln.Record, index: ln.Feature) -> None:
    """Keep old run uids as a column while moving the display name to the index."""
    from django.db import transaction

    schema = frame.schema
    if schema.index is not None and schema.index.uid == index.uid:
        return
    if schema.index is None or schema.index.name != RUN_UID:
        sys.exit(f"{frame.name} schema has an unexpected index")
    if ln.Record.filter(schema=schema).exclude(pk=frame.pk).exists():
        sys.exit(f"schema {schema.uid} is shared; refusing to change its index")
    with transaction.atomic(using=schema._state.db):
        schema.add(index)
        names = []
        for record in ln.Record.filter(type=frame, is_type=False).select_related("run"):
            # Stage the new index as a normal feature first. Schema.save then
            # migrates run_uid out of Record.name and promotes this name into it.
            name = record.name
            if record.run_id is not None:
                name = record.run.name or run_name(
                    record.run.params or {}, default=name
                )
            names.append(ln.models.RecordJson(record=record, feature=index, value=name))
        # Write only the new index values. Replacing all feature annotations
        # would unnecessarily rewrite every artifact link and be slow remotely.
        ln.models.RecordJson.objects.using(schema._state.db).bulk_create(
            names,
            update_conflicts=True,
            unique_fields=["record", "feature"],
            update_fields=["value"],
        )
        schema.index = index
        schema.save(index_name_conflict="keep_feature")


def ensure_run_schema(
    frame: ln.Record, columns: dict[str, object]
) -> tuple[ln.Feature, dict[str, ln.Feature]]:
    """Make the runs frame a sheet whose columns are the experiment parameters."""
    experiment_name = frame.type.name if frame.type is not None else frame.name
    index = ensure_run_index(frame, experiment_name)
    features = {
        name: ensure_feature(name, feature_dtype(value))
        for name, value in columns.items()
    }
    # Reuse the former private index feature so existing uid values survive
    # the index migration and remain visible as a separate sheet column.
    features[RUN_UID] = ensure_private_index(
        frame,
        experiment_name=experiment_name,
        feature_name=RUN_UID,
        description=f"Run uid for {experiment_name}.",
        extra_key="run_index_feature_uid",
    )
    features.update(run_metadata_features())
    features[OBSERVATIONS_TYPE] = ensure_run_observations_feature(frame.type)
    schema = frame.schema
    if schema is None:
        schema = ln.Schema(
            [feature.with_config(optional=True) for feature in features.values()],
            index=index,
            name=f"{experiment_name} runs",
            description=f"Config columns for {experiment_name} benchmark runs.",
        ).save()
        if ln.Record.filter(schema=schema).exclude(pk=frame.pk).exists():
            sys.exit(f"schema {schema.uid} is already used by another record")
        frame.schema = schema
        frame.save()
    else:
        _migrate_run_name_index(frame, index)
        from django.db import transaction

        members = {feature.name: feature for feature in schema.members.all()}
        for name, feature in features.items():
            old = members.get(name)
            if old is not None and old.uid != feature.uid:
                if old.dtype_as_str != "int" or feature.dtype_as_str != "list[int]":
                    raise ValueError(
                        f"Cannot change run column {name!r} from {old.dtype_as_str} to {feature.dtype_as_str}"
                    )
                # Preserve historical scalar counts as singleton lists only in
                # this experiment's run sheet; other sheets keep their int feature.
                with transaction.atomic(using=frame._state.db):
                    schema.optionals.remove(old)
                    schema.remove(old)
                    schema.add(feature)
                    for row in ln.models.RecordJson.filter(
                        record__type=frame, feature=old
                    ):
                        row.feature, row.value = feature, [row.value]
                        row.save()
            elif old is None:
                schema.add(feature)
        # Never delete historical columns/values when a new config omits them.
    return index, features


def _migrate_failed_column(
    experiment: ln.Record, members: list[ln.Feature], succeeded: ln.Feature
) -> None:
    """Copy the old failed flag onto succeeded, inverted, before that column is dropped."""
    failed = next((feature for feature in members if feature.name == "failed"), None)
    if failed is None or failed.uid == succeeded.uid:
        return
    index = None if experiment.schema is None else experiment.schema.index
    for record in ln.Record.filter(type=experiment, is_type=False):
        values = record.features.get_values()
        raw = values.get("failed")
        if raw is None or "succeeded" in values:
            continue
        payload: dict[ln.Feature, object] = {succeeded: not bool(raw)}
        if index is not None:
            payload[index] = record.name
        record.features.add_values(payload)


def _clear_feature_values(experiment: ln.Record, features: list[ln.Feature]) -> None:
    """Drop removed columns from existing run records. One call per feature.

    remove_values returns early when a record has no value for that feature,
    so a combined call would skip the rest of the list.
    """
    for record in ln.Record.filter(type=experiment, is_type=False):
        for feature in features:
            record.features.remove_values(feature)


def _set_description(record: ln.Record, description: str) -> ln.Record:
    if record.description != description:
        record.description = description
        record.save()
    return record


def _detach_legacy_run_schema(experiment: ln.Record) -> None:
    """Move a schema that still sits on the experiment page onto its runs frame.

    Older layouts stored run rows directly on the experiment type. A page can
    hold child types; a frame cannot, so the schema and rows move together.
    """
    if experiment.schema is None:
        return
    schema = experiment.schema
    data_records = list(ln.Record.filter(type=experiment, is_type=False))
    extra = dict(experiment.extra_data or {})
    experiment.schema = None
    experiment.save()
    runs = ensure_type(RUNS_TYPE, type_record=experiment)
    if runs.schema is not None and runs.schema.uid != schema.uid:
        sys.exit(f"{runs.name} already has schema {runs.schema.uid}")
    runs.schema = schema
    runs_extra = dict(runs.extra_data or {})
    stored = extra.get("run_index_feature_uid")
    if isinstance(stored, str):
        runs_extra["run_index_feature_uid"] = stored
    runs.extra_data = runs_extra
    runs.description = f"Benchmark runs of {experiment.name}."
    runs.save()
    for record in data_records:
        record.type = runs
        record.save()


def ensure_runs_frame(experiment: ln.Record) -> ln.Record:
    """The runs sheet under the experiment page."""
    _detach_legacy_run_schema(experiment)
    runs = ensure_type(RUNS_TYPE, type_record=experiment)
    set_notes(
        runs,
        "One record per benchmark execution, with its configuration and status. "
        "Open a run's **observations** field to find its completed measurements. "
        "Derived plots and summaries live in the experiment's **analysis** records.",
    )
    return _set_description(runs, f"Benchmark runs of {experiment.name}.")


def ensure_run_observations_feature(experiment: ln.Record) -> ln.Feature:
    """The forward navigation field from an execution to its observations."""
    frame = ensure_type(OBSERVATIONS_TYPE, type_record=experiment)
    scope = ensure_feature_type(f"{experiment.name} observation links")
    feature = ln.Feature.filter(
        name=OBSERVATIONS_TYPE, type=scope, is_type=False
    ).one_or_none()
    if feature is None:
        feature = ln.Feature(
            name=OBSERVATIONS_TYPE, dtype=list[frame], type=scope
        ).save()
    return feature


def ensure_analysis_index(frame: ln.Record, experiment_name: str) -> ln.Feature:
    """A separate index so the analysis sheet does not share another experiment's schema."""
    return ensure_private_index(
        frame,
        experiment_name=experiment_name,
        feature_name=ANALYSIS_INDEX,
        description=f"Analysis run uid for {experiment_name}.",
        extra_key="analysis_index_feature_uid",
    )


def ensure_analysis_frame(experiment: ln.Record) -> ln.Record:
    """A sheet, not a page: each analysis is one row that links its artifacts."""
    frame = ensure_type(ANALYSIS_TYPE, type_record=experiment)
    frame = _set_description(frame, f"Analyses of {experiment.name}.")
    set_notes(
        frame,
        "Derived plots and summary tables produced by separate analysis executions. "
        "Each record explains its method and links its output files. "
        "Source measurements belong to the benchmark runs and observations; "
        "the analysis has its own execution provenance.",
    )
    index = ensure_analysis_index(frame, experiment.name)
    title = ensure_described_feature("title", "str", str, "Title of the analysis.")
    metadata = run_metadata_features()
    members = [title, metadata["started_at"], metadata["artifact"]]
    if frame.schema is None:
        schema = ln.Schema(
            [feature.with_config(optional=True) for feature in members],
            index=index,
            name=f"{experiment.name} analysis",
            description=f"Analysis records for {experiment.name}.",
        ).save()
        if ln.Record.filter(schema=schema).exclude(pk=frame.pk).exists():
            sys.exit(f"schema {schema.uid} is already used by another record")
        frame.schema = schema
        frame.save()
        return frame
    schema = frame.schema
    if schema.index is None or schema.index.uid != index.uid:
        sys.exit(f"{frame.name} schema is not indexed by its analysis uid")
    present = {feature.name for feature in schema.members.all()}
    missing = [feature for feature in members if feature.name not in present]
    if missing:
        if ln.Record.filter(schema=schema).exclude(pk=frame.pk).exists():
            sys.exit(f"schema {schema.uid} is shared; refusing to change columns")
        schema.add(missing)
    return frame


def require_child(experiment: ln.Record, name: str) -> ln.Record:
    child = record_by_name(name, type_record=experiment)
    if child is None:
        sys.exit(f"{experiment.name} has no {name} record type")
    return child


def record_run(
    experiment: ln.Record,
    params: dict,
    artifacts: list[ln.Artifact],
    *,
    instance: str,
    exit_code: int | None = None,
    run: ln.Run | None = None,
) -> ln.Record:
    """Create or update the data record for the active benchmark run.

    The record's type is the runs frame under the experiment page. Its name
    comes from config.name (falling back to the run uid for older configs). Its
    reference is the Lamin run URL. The sheet stores the config, the run start
    time, whether it succeeded, and links to the measurement artifacts.
    Re-entering the same Lamin run updates that record instead of adding
    another row.
    """
    run = run or ln.context.run
    if run is None:
        sys.exit("record_run requires an active ln.track() run")
    if run.started_at is None:
        sys.exit("benchmark run has no start time")
    runs = ensure_runs_frame(experiment)
    information = (run.extra_data or {}).get("run_info", {})
    if set(information) & set(params):
        raise ValueError("Run information must not overwrite config parameters")
    columns = config_columns({**params, **information})
    index, features = ensure_run_schema(runs, columns)
    extra = run.extra_data or {}
    environment = extra.get("environment", "modal" if extra.get("modal") else "local")
    if environment not in {"local", "modal"}:
        raise ValueError("Run environment must be local or modal")
    name = run_name(params, default=run.uid)
    if run.name != name:
        run.name = name
        run.save(update_fields=["name"])
    for key, value in list(columns.items()):
        if features[key].dtype_as_str == "list[int]" and isinstance(value, int):
            columns[key] = [value]
    values = {
        index: name,
        features[RUN_UID]: run.uid,
        **{features[name]: value for name, value in columns.items()},
        features["started_at"]: naive_utc(run.started_at),
        features["succeeded"]: exit_code == 0,
        features["environment"]: environment,
    }
    if artifacts:
        values[features["artifact"]] = artifacts
    description = f"Benchmark run of {experiment.name}."
    if exit_code is not None:
        description = f"{description} Exit code {exit_code}."
    reference = f"https://lamin.ai/{instance}/run/{run.uid}"
    record = ln.Record.filter(type=runs, run=run).one_or_none()
    if record is None:
        record = ln.Record.filter(type=runs, reference=reference).one_or_none()
    if record is None:
        record = ln.Record(
            name=name,
            type=runs,
            _search_names=False,
            description=description,
            reference=reference,
            reference_type="url",
            features=values,
        )
        record.run = run
        record.save()
    else:
        changed = False
        if record.description != description:
            record.description = description
            changed = True
        if record.reference != reference or record.reference_type != "url":
            record.reference = reference
            record.reference_type = "url"
            changed = True
        if changed:
            record.save()
        # Preserve observation links as the parent refreshes status and run info.
        record.features.update_values(values)
    record.transforms.add(run.transform)
    record.runs.add(run)
    if not runs.input_of_runs.filter(pk=run.pk).exists():
        runs.input_of_runs.add(run)
    _link_run_artifacts(record, features["artifact"], artifacts)
    set_notes(
        record,
        f"One execution of the {experiment.name} benchmark. "
        "Open the **observations** field for its completed measurements and files.",
    )
    return record


def ensure_observation_frame(experiment: ln.Record) -> ln.Record:
    frame = ensure_type(OBSERVATIONS_TYPE, type_record=experiment)
    set_notes(
        frame,
        "Completed measurement snapshots from benchmark executions. "
        "Each record belongs to one benchmark run. "
        "Open **observation** to read its file guide, **experiment_run** to return "
        "to its parent run, or **artifact** to find its measurement files.",
    )
    metadata = run_metadata_features()
    run_type = ensure_runs_frame(experiment)
    scope = ensure_feature_type(f"{experiment.name} observation links")
    link = ln.Feature.filter(
        name="experiment_run", type=scope, is_type=False
    ).one_or_none()
    if link is None:
        link = ln.Feature(name="experiment_run", dtype=run_type, type=scope).save()
    observation_link = ln.Feature.filter(
        name="observation", type=scope, is_type=False
    ).one_or_none()
    if observation_link is None:
        observation_link = ln.Feature(
            name="observation", dtype=frame, type=scope
        ).save()
    recorded_at = ln.Feature.filter(
        name="recorded_at", type=scope, is_type=False
    ).one_or_none()
    if recorded_at is None:
        recorded_at = ln.Feature(name="recorded_at", dtype=datetime, type=scope).save()
    columns = [observation_link, recorded_at, link, metadata["artifact"]]
    if frame.schema is None:
        frame.schema = ln.Schema(
            [feature.with_config(optional=True) for feature in columns],
            name=f"{experiment.name} observations",
        ).save()
        frame.save()
    else:
        present = {feature.uid for feature in frame.schema.members.all()}
        missing = [feature for feature in columns if feature.uid not in present]
        if missing:
            frame.schema.add(missing)
    schema = frame.schema
    first = [observation_link.uid, recorded_at.uid]
    order = first + [
        feature.uid for feature in schema.members.all() if feature.uid not in first
    ]
    # LaminDB 2.12 stores schema column display order as feature UIDs in af/2.
    aux = dict(schema._aux or {})
    config = dict(aux.get("af") or {})
    if config.get("2") != order:
        schema._aux = {**aux, "af": {**config, "2": order}}
        schema.save(update_fields=["_aux"])
    return frame


def _link_run_observation(run_record: ln.Record, observation: ln.Record) -> None:
    feature = run_record.type.schema.members.get(name=OBSERVATIONS_TYPE)
    observations = [
        link.value
        for link in run_record.values_record.filter(feature=feature)
        .select_related("value")
        .order_by("id")
    ]
    if observation not in observations:
        observations.append(observation)
    # update_values validates the complete row, including its required name
    # index. add_values validates only the new values and misses that index.
    run_record.features.update_values({feature: observations})


def record_observation(
    experiment, run_record, name, values, artifacts, notes, instance
):
    from benchmarks.observations import observation_timestamp

    frame = ensure_observation_frame(experiment)
    schema = frame.schema
    members = {feature.name: feature for feature in schema.members.all()}
    values = dict(values)
    timestamp = values.pop("recorded_at", None)
    run = ln.context.run
    record = ln.Record.filter(type=frame, run=run, name=name).one_or_none()
    recorded_at = (
        observation_timestamp(timestamp)
        if timestamp is not None
        else (record.created_at if record is not None else datetime.now(UTC))
    )
    annotations = {
        members["experiment_run"]: run_record,
        members["recorded_at"]: naive_utc(recorded_at),
    }
    for key, value in values.items():
        if value is None:
            continue
        dtype = feature_dtype(value)
        feature = members.get(key)
        if feature is None:
            feature = ensure_feature(key, dtype)
            schema.add(feature)
        elif feature.dtype_as_str != dtype:
            raise ValueError(f"Observation feature {key!r} changed type")
        annotations[feature] = value
    annotations[members["artifact"]] = artifacts
    if record is None:
        record = ln.Record(
            name=name,
            type=frame,
            _search_names=False,
            features=annotations,
            reference=f"https://lamin.ai/{instance}/run/{run.uid}",
            reference_type="url",
        )
        record.run = run
        record.save()
    if timestamp is None:
        annotations[members["recorded_at"]] = naive_utc(record.created_at)
    annotations[members["observation"]] = record
    record.features.set_values(annotations)
    # Creator provenance lives in record.run and the experiment_run feature.
    # Tagging the entire run here would include every milestone's artifacts in
    # the observation's Artifacts tab, rather than just its direct file links.
    _link_run_artifacts(record, members["artifact"], artifacts)
    set_notes(record, notes)
    _link_run_observation(run_record, record)
    return record


def record_analysis(
    experiment: ln.Record,
    artifacts: list[ln.Artifact],
    *,
    instance: str,
    title: str | None = None,
    description: str | None = None,
    notes: str | None = None,
) -> ln.Record:
    """Create or update the analysis row for the active run and link its artifacts.

    Title is a sheet column. The row name stays the analysis run uid. Description
    and notes are the record description and readme.
    """
    run = ln.context.run
    if run is None:
        sys.exit("record_analysis requires an active ln.track() run")
    if run.started_at is None:
        sys.exit("analysis run has no start time")
    if not artifacts:
        sys.exit("analysis record requires artifacts")
    if title is not None and not title.strip():
        sys.exit("analysis title must be a non-empty string")
    if description is not None and not description.strip():
        sys.exit("analysis description must be a non-empty string")
    frame = ensure_analysis_frame(experiment)
    if frame.schema is None or frame.schema.index is None:
        sys.exit(f"{frame.name} has no indexed schema")
    index = frame.schema.index
    features = {feature.name: feature for feature in frame.schema.members.all()}
    artifact_feature = features.get("artifact")
    started_at = features.get("started_at")
    title_feature = features.get("title")
    if artifact_feature is None or started_at is None or title_feature is None:
        sys.exit(f"{frame.name} schema is missing title, started_at, or artifact")
    values = {
        index: run.uid,
        started_at: naive_utc(run.started_at),
        artifact_feature: artifacts,
    }
    if title is not None:
        values[title_feature] = title.strip()
    description = (
        description.strip()
        if description is not None
        else f"Analysis of {experiment.name}."
    )
    reference = f"https://lamin.ai/{instance}/run/{run.uid}"
    record = ln.Record.filter(type=frame, name=run.uid).one_or_none()
    if record is None:
        record = ln.Record(
            type=frame,
            description=description,
            reference=reference,
            reference_type="url",
            features=values,
        ).save()
    else:
        changed = False
        if record.description != description:
            record.description = description
            changed = True
        if record.reference != reference or record.reference_type != "url":
            record.reference = reference
            record.reference_type = "url"
            changed = True
        if changed:
            record.save()
        record.features.set_values(values)
    if not frame.input_of_runs.filter(pk=run.pk).exists():
        frame.input_of_runs.add(run)
    _link_run_artifacts(record, artifact_feature, artifacts)
    if notes is not None:
        set_notes(record, notes)
    return record


def _link_run_artifacts(
    record: ln.Record, feature: ln.Feature, artifacts: list[ln.Artifact]
) -> None:
    """Sheet column plus the record annotation. Both must exist for each file."""
    for artifact in artifacts:
        if not ln.models.RecordArtifact.filter(
            record=record, feature=feature, value=artifact
        ).exists():
            ln.models.RecordArtifact(
                record=record, feature=feature, value=artifact
            ).save()
        if not ln.models.ArtifactRecord.filter(
            artifact=artifact, record=record, feature=None
        ).exists():
            ln.models.ArtifactRecord(artifact=artifact, record=record).save()
        if not ln.models.RecordArtifact.filter(
            record=record, feature=feature, value=artifact
        ).exists():
            sys.exit(
                f"artifact {artifact.uid} was not linked on run record {record.uid}"
            )


def experiment_docs(folder: Path) -> tuple[str, str]:
    """Description comes from README frontmatter. Notes are the body."""
    path = folder / README
    lines = path.read_text().splitlines(keepends=True)
    if not lines or lines[0].strip() != "---":
        sys.exit(f"experiment README is missing frontmatter: {path}")
    end = next(
        (
            index
            for index, line in enumerate(lines[1:], start=1)
            if line.strip() == "---"
        ),
        None,
    )
    if end is None:
        sys.exit(f"experiment README frontmatter is not closed: {path}")
    try:
        meta = yaml.safe_load("".join(lines[1:end]))
    except yaml.YAMLError as error:
        sys.exit(f"could not read README frontmatter in {path}: {error}")
    if not isinstance(meta, dict):
        sys.exit(f"experiment README frontmatter must be a mapping: {path}")
    description = meta.get("description")
    if not isinstance(description, str) or not description.strip():
        sys.exit(f"experiment README frontmatter needs a description: {path}")
    return description.strip(), "".join(lines[end + 1 :]).lstrip("\n")


def sync_experiment(path: Path, params: dict | None = None) -> ln.Record:
    """Update the experiment page and its runs and analysis frames."""
    parent = ensure_type(LOAD_BENCHMARKS)
    experiment = ensure_type(path.name, type_record=parent)
    description, notes = experiment_docs(path)
    reference = relative_reference(path)
    changed = False
    if experiment.description != description:
        experiment.description = description
        changed = True
    if experiment.reference != reference or experiment.reference_type != "path":
        experiment.reference = reference
        experiment.reference_type = "path"
        changed = True
    if changed:
        experiment.save()
    set_notes(experiment, notes)
    runs = ensure_runs_frame(experiment)
    ensure_analysis_frame(experiment)
    ensure_observation_frame(experiment)
    if params is not None:
        ensure_run_schema(runs, config_columns(params))
    return experiment


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    path = experiment_path(args.experiment)
    params = resolve_parameters(path, read_config())
    instance = instance_from_env(BENCHMARK_INSTANCE_ENV, BENCHMARK_INSTANCE)
    reference = relative_reference(path)

    ln.connect(instance)
    ln.track(params={"experiment": reference})
    try:
        record = sync_experiment(path, params)
        print(f"experiment: https://lamin.ai/{instance}/record/{record.uid}")
        for name in (RUNS_TYPE, OBSERVATIONS_TYPE, ANALYSIS_TYPE):
            child = require_child(record, name)
            kind = "frame" if child.schema is not None else "page"
            print(f"{name}: https://lamin.ai/{instance}/record/{child.uid} ({kind})")
            if child.schema is None:
                continue
            index_name = None if child.schema.index is None else child.schema.index.name
            columns = [
                column
                for column in child.schema.members.values_list("name", flat=True)
                if column != index_name
            ]
            print(f"{name} columns: {', '.join(columns)}")
    finally:
        ln.finish()


if __name__ == "__main__":
    main()
