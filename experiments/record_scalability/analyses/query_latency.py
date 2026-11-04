"""Summarize and plot query latency within one benchmark run record.

Usage: python experiments/record_scalability/analyses/query_latency.py RUN_RECORD_UID
Python: analyze(run_record) or analyze(run_record_uid)
"""

from __future__ import annotations

import math
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import matplotlib
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

from experiments.record_scalability.analyses.common import (
    analysis_run,
    arguments,
    artifacts,
    measurement,
    numeric,
    save_analysis,
)
from experiments.record_scalability.analyses.query_styles import COLORS, LABELS

NAME = "query_latency"
TITLE = "Query latency by intervention population"
DESCRIPTION = (
    "Latency distributions per query and population within one benchmark execution."
)


def load_samples(ln, source, observations) -> pd.DataFrame:
    """Read combined timings plus status, and historical per-query artifacts."""
    frames = []
    for size, observation, values in observations:
        observation.input_of_runs.add(ln.context.run)
        inputs = artifacts(ln, observation)
        status_tables = [
            a for a in inputs if Path(a.key or "").name == "query_status.parquet"
        ]
        if len(status_tables) > 1:
            raise ValueError("Duplicate query status tables")
        statuses = {}
        expected = values.get(
            "n_repetitions", (source.run.params or {}).get("n_repetitions")
        )
        if status_tables:
            table = measurement(status_tables[0])
            if table.empty or table["query_name"].duplicated().any():
                raise ValueError("Empty or duplicate query status rows")
            for column in (
                "completed_repetitions",
                "requested_repetitions",
                "failure_count",
                "total_attempts",
            ):
                table[column] = numeric(table, column, integral=True)
            if not numeric(table, "n_rows", integral=True).eq(size).all():
                raise ValueError("Query status population disagrees with observation")
            for row in table.to_dict("records"):
                name = row["query_name"]
                completed, requested = (
                    row["completed_repetitions"],
                    row["requested_repetitions"],
                )
                if not isinstance(name, str) or not name.strip() or requested < 1:
                    raise ValueError("Invalid query status")
                if expected is not None and requested != expected:
                    raise ValueError(
                        "Query status repetition target disagrees with observation"
                    )
                if row["total_attempts"] != completed + row["failure_count"]:
                    raise ValueError("Query attempt counts disagree")
                if row["status"] == "completed":
                    valid = completed == requested and row["failure_count"] < 5
                else:
                    valid = (
                        row["status"] == "skipped"
                        and completed < requested
                        and row["failure_count"] == 5
                    )
                if not valid:
                    raise ValueError(f"Invalid completion status for {name}")
                statuses[name] = row
                if row["status"] == "skipped":
                    print(
                        f"[warn] {name} at {size} rows: skipped after five failures; {completed}/{requested} successful repetitions"
                    )
        seen = set()
        combined = False
        for artifact in inputs:
            filename = Path(artifact.key or "")
            if filename.suffix != ".parquet" or filename.stem in {
                "insert",
                "insert_batches",
                "explain",
                "health",
                "table_distribution",
                "query_errors",
                "query_status",
            }:
                continue
            frame = measurement(artifact)
            if filename.stem == "query_timings":
                if combined or not statuses:
                    raise ValueError(
                        "Combined timings require one status table and one timings table"
                    )
                combined = True
            if frame.empty or "measurement_kind" not in frame:
                continue
            if not frame["measurement_kind"].eq("lookup").all():
                continue
            if "query_name" not in frame or frame["query_name"].isna().any():
                raise ValueError(
                    f"Query artifact {artifact.uid} must identify its queries"
                )
            for name, group in frame.groupby("query_name", sort=False):
                if not isinstance(name, str) or not name.strip() or name in seen:
                    raise ValueError(
                        f"Invalid or duplicate query {name!r} at {size} rows"
                    )
                seen.add(name)
                group = group.copy()
                group["latency_ms"] = numeric(group, "latency_ms")
                group["repetition"] = numeric(
                    group, "repetition", integral=True, positive=True
                )
                if (
                    "n_rows" in group
                    and not numeric(group, "n_rows", integral=True).eq(size).all()
                ):
                    raise ValueError(
                        f"Measurement population disagrees with observation {observation.uid}"
                    )
                status = statuses.get(name)
                if filename.stem == "query_timings" and status is None:
                    raise ValueError(f"Missing query status for {name}")
                count = status["completed_repetitions"] if status else expected
                if sorted(group["repetition"].tolist()) != list(
                    range(1, len(group) + 1)
                ) or (count is not None and len(group) != count):
                    raise ValueError(
                        f"Incomplete repetitions for {name} at {size} rows"
                    )
                frames.append(
                    group.assign(
                        n_rows=size,
                        source_run_record_uid=source.uid,
                        source_run_uid=source.run.uid,
                        observation_uid=observation.uid,
                        recorded_at=values.get("recorded_at"),
                        source_artifact_uid=artifact.uid,
                        query_status=status["status"] if status else "completed",
                        failure_count=status["failure_count"] if status else 0,
                        requested_repetitions=status["requested_repetitions"]
                        if status
                        else len(group),
                    )
                )
        if statuses:
            if not combined or seen != {
                name
                for name, row in statuses.items()
                if row["completed_repetitions"] > 0
            }:
                raise ValueError("Query status and saved timing coverage disagree")
        elif not seen:
            raise ValueError(
                f"Observation {observation.uid} has no query latency tables"
            )
    if not frames:
        raise ValueError(
            "The selected run has no successful query measurements; inspect query_errors and query_status"
        )
    return pd.concat(frames, ignore_index=True).sort_values(
        ["query_name", "n_rows", "repetition"]
    )


def statistics(latencies: pd.Series) -> dict:
    """Linear quantiles and Tukey's 1.5-IQR adjacent-value whiskers."""
    if latencies.empty:
        return {"count": 0}
    q1, median, q3 = (float(latencies.quantile(q)) for q in (0.25, 0.5, 0.75))
    iqr = q3 - q1
    lower, upper = q1 - 1.5 * iqr, q3 + 1.5 * iqr
    inside = latencies.between(lower, upper)
    outliers = latencies[~inside].tolist()
    return {
        "count": len(latencies),
        "latency_min_ms": float(latencies.min()),
        "latency_max_ms": float(latencies.max()),
        "latency_mean_ms": float(latencies.mean()),
        "latency_std_ms": float(latencies.std(ddof=1)) if len(latencies) > 1 else None,
        "latency_q1_ms": q1,
        "latency_median_ms": median,
        "latency_q3_ms": q3,
        "latency_iqr_ms": iqr,
        **{
            f"latency_p{int(q * 100):02d}_ms": float(latencies.quantile(q))
            for q in (0.01, 0.05, 0.90, 0.95, 0.99)
        },
        "lower_fence_ms": lower,
        "upper_fence_ms": upper,
        "lower_whisker_ms": float(latencies[inside].min()),
        "upper_whisker_ms": float(latencies[inside].max()),
        "outlier_count": len(outliers),
        "outlier_latencies_ms": outliers,
    }


def summarize(samples: pd.DataFrame) -> pd.DataFrame:
    rows = []
    provenance = [
        "source_run_record_uid",
        "source_run_uid",
        "observation_uid",
        "recorded_at",
        "source_artifact_uid",
    ]
    for (query, size), group in samples.groupby(["query_name", "n_rows"], sort=True):
        group = group.sort_values("repetition")
        first = group.loc[group.repetition.eq(1), "latency_ms"]
        warm = group.loc[group.repetition.gt(1), "latency_ms"]
        rows.append(
            {
                "query_name": query,
                "n_rows": int(size),
                **{key: group[key].iloc[0] for key in provenance},
                **statistics(group["latency_ms"]),
                **{
                    key: group[key].iloc[0]
                    for key in (
                        "query_status",
                        "failure_count",
                        "requested_repetitions",
                        "aggregation",
                        "result_format",
                    )
                    if key in group
                },
                "first_call_latency_ms": float(first.iloc[0])
                if not first.empty
                else None,
                **{f"warm_{key}": value for key, value in statistics(warm).items()},
                "repetitions": group["repetition"].tolist(),
                "latencies_ms": group["latency_ms"].tolist(),
            }
        )
    return pd.DataFrame(rows)


def latency_figure(summary: pd.DataFrame):
    queries = sorted(
        summary["query_name"].unique(),
        key=lambda name: (
            name not in LABELS,
            list(LABELS).index(name) if name in LABELS else name,
        ),
    )
    columns = min(2, len(queries))
    rows = math.ceil(len(queries) / columns)
    figure, axes = plt.subplots(
        rows,
        columns,
        squeeze=False,
        sharex=False,
        sharey=False,
        figsize=(7 * columns, 4 * rows),
        layout="constrained",
    )
    for axis, query in zip(axes.flat, queries, strict=False):
        group = summary[summary.query_name.eq(query)].sort_values("n_rows")
        boxes = [
            {
                "label": f"{int(row.n_rows):,}",
                "med": row.latency_median_ms,
                "q1": row.latency_q1_ms,
                "q3": row.latency_q3_ms,
                "whislo": row.lower_whisker_ms,
                "whishi": row.upper_whisker_ms,
                "mean": row.latency_mean_ms,
                "fliers": row.outlier_latencies_ms,
            }
            for row in group.itertuples(index=False)
        ]
        artists = axis.bxp(
            boxes,
            showmeans=True,
            showfliers=True,
            patch_artist=True,
            meanprops={
                "marker": "^",
                "markerfacecolor": "#2CA02C",
                "markeredgecolor": "#2CA02C",
            },
            medianprops={"color": "#222222", "linewidth": 1.5},
        )
        for box in artists["boxes"]:
            box.set(facecolor=COLORS.get(query, "#3266A8"), alpha=0.45)
        axis.set(
            title=LABELS.get(query, query),
            xlabel="Intervention records",
            ylabel="Latency (ms)",
        )
        axis.tick_params(axis="x", labelrotation=35)
        axis.grid(axis="y", alpha=0.2)
        axis.spines[["top", "right"]].set_visible(False)
    for axis in list(axes.flat)[len(queries) :]:
        axis.set_visible(False)
    figure.suptitle(TITLE, fontsize=16)
    figure.legend(
        handles=[
            Line2D(
                [],
                [],
                marker="^",
                linestyle="none",
                color="#2CA02C",
                label="Mean (all calls)",
            ),
            Line2D([], [], color="#222222", linewidth=1.5, label="Median"),
        ],
        loc="outside lower center",
        ncol=2,
        frameon=False,
    )
    return figure


def analyze(run_record):
    """Create and upload one analysis for a benchmark run Record or its UID."""
    with analysis_run(run_record, Path(__file__), NAME) as (
        ln,
        instance,
        source,
        observations,
    ):
        summary = summarize(load_samples(ln, source, observations))
        figure = latency_figure(summary)
        notes = (
            f"# {TITLE}\n\nSource run record: {source.uid}. "
            "One row per query and population. Successful repetitions, including the first successful repetition, "
            "contribute to the boxes. Failed attempts and retry waits are excluded; query_status, "
            "failure_count and requested_repetitions expose partial coverage. Queries with no successes "
            "are omitted from plots; inspect the observation query_status and query_errors tables. "
            "A retried first repetition may already have warmed caches. First-repetition latency and "
            "later-repetition statistics are separate columns. "
            "Quantiles use linear interpolation; whiskers end at observations within 1.5 IQR of Q1/Q3. "
            "Standard deviation uses ddof=1 and is absent for one sample. Tail percentiles describe "
            "the observed calls; with few repetitions they are not reliable tail estimates. "
            "Every facet has independent categorical population and latency axes."
        )
        try:
            return save_analysis(
                ln, instance, source, NAME, TITLE, DESCRIPTION, notes, summary, figure
            )
        finally:
            plt.close(figure)


def main(argv=None):
    args = arguments(__doc__, argv)
    analyze(args.run_record)


if __name__ == "__main__":
    main()
