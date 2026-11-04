---
description: Intervention insertion and query latency as the database grows through population milestones
---

# Record scalability

This experiment progressively grows a synthetic intervention dataset in a LaminDB
instance and measures read and write latency across different query and insertion
scenarios. It evaluates how performance changes with database population while
keeping the structure of individual records and their relationships consistent.

## Finding runs, measurements, and analyses

The experiment page describes the workload. Its three sub-records separate
execution, measurements, and interpretation:

| Sub-record | One row represents | What to find there |
| --- | --- | --- |
| `runs` | One execution with a particular configuration | Parameters, starting population, start time, environment, status, and the `observations` field linking that run's completed milestones. |
| `observations` | One completed population milestone within a run | Measurements and SQL plans for that population. Open the `observation` field for the record and its file guide, `experiment_run` for its parent run, and `artifact` for its files. |
| `analysis` | One separately executed analysis of a selected benchmark run | Derived tables and plots across that run's completed observations. Each record explains its method, lists its output files, and links back to the source benchmark run. |

For example, a run targeting `[100, 1000]` produces two observations, one at each
population. Running the query-latency analysis creates a separate analysis
record summarizing those observations. Repeating the benchmark creates another
run and its own observations; it does not add measurements to the previous run.
Completed observations remain useful if the run fails at a later milestone.
An observation is published only when the milestone finishes; an unfinished
batch's diagnostics remain under `.pending` rather than appearing as a completed
observation.

The benchmark run record is the configuration-and-results entry in `runs`.
Its linked Lamin Run records execution provenance. Each analysis has its own
Lamin Run, distinct from the benchmark execution it reads.

## Setup

The dataset models interventions linked to genes, small molecules, and suppliers.
All entities are typed `ln.Record` objects with synthetic values.
The experiment reproduces database objects and relationships rather than biological content,
notes, or large payloads.

By default, the dataset contains:

- **Genes**: controlled by `n_genes`. Stays fixed as the intervention population grows.
- **Small molecules**: controlled by `n_molecules`. Stays fixed as the intervention population grows.
- **Suppliers**: a fixed catalog set to 10.
- **Interventions**: each linked to one supplier, 3–5 genes, and 1–3 small
  molecules. The `genes_per_record_*` and `small_molecules_per_record_*` settings
  control these link counts.
- **Five scalar features per intervention**: `dose`, `protocol`, `treatment_date`,
  `treatment_started_at`, and `treatment_time_min`. The treatment timestamp is a
  synthetic UTC datetime; `created_at` is the native record creation timestamp.
- **A datetime in `Record.extra_data`**: `extra_data["treatment_started_at"]`
  duplicates the treatment timestamp as an ISO 8601 string with a UTC offset,
  for example `"2025-01-02T03:04:05+00:00"`. JSON has no native datetime type.
  Using the same values as the feature makes their sorting results comparable.

The `n_rows` setting defines cumulative intervention population milestones.
For example, `[100, 1000]` inserts up to 100 interventions, measures queries, then
continues to 1,000 and measures again. Insertions use batches of up to 1,000
interventions, stopping exactly at each milestone. `n_batch` controls the batch
lookup query, not insertion size.

The batch importer saves feature values first, then a bulk update sets
`extra_data` on those same records inside the insertion transaction. Both writes
are included in insertion latency and roll back together if an attempt fails.
Existing populations must have matching timestamps in the feature and
`extra_data` before they can be resumed; older populations need a reset or a
backfill from the feature. The runner checks this before measuring queries.

Each insertion batch has **five attempts total** (at most four retries), waiting
1, 2, 4 and 8 seconds. A failed attempt rolls back the complete batch. Every
attempt records success/failure, save time, retry wait, exception type/message,
underlying cause, and PostgreSQL SQLSTATE when available. A successful retry
retains earlier failures in `attempts_json` and the last error in
`last_error_type` / `last_error_message`. The budget resets for each batch.
The fifth failure stops the run and leaves `insert_batches.parquet` in the
failed observation's `.pending` directory; that milestone is not published.

Timed queries have a **five-failure budget per query type at each milestone**,
shared across repetitions. A failure retries the same repetition after 1, 2, 4
or 8 seconds; a success does not reset the failure budget. After five failures,
the remaining repetitions and the diagnostic replay of that query are skipped.
Other query types and population milestones continue. Successful attempts,
failed attempts and completion status are checkpointed separately after every
attempt. Connection recovery, retry waits and checkpoint writes are outside
successful query timers. Interrupts and file-write failures still stop the run.
A run can finish successfully with skipped queries: inspect `query_status.parquet`
and the observation's coverage summary rather than treating run success as full
query coverage.

At each milestone, the experiment refreshes PostgreSQL statistics with `ANALYZE`,
executes the queries below, and saves an observation containing query timings,
cumulative insertion timings, query plans, and database table statistics. The
parent uploads completed observations while the experiment continues.

## Queries

Each query targets `n_repetitions` successful repetitions at every milestone. Types, features,
filters, and reproducible UID samples are resolved before timing. `uid` is one
sampled intervention UID; `uids` contains up to `n_batch` sampled UIDs. All results
are fully evaluated inside the timer.

The examples use these objects and filters from the resolved config (`params`):

```python
from datetime import datetime

import lamindb as ln

intervention = ln.Record.get(name="Intervention", is_type=True)
gene_type = ln.Record.get(name="Gene", is_type=True)
gene = ln.Record.filter(type=gene_type, is_type=False, name=params["query_gene"]).one()
gene_feature = ln.Feature.get(name="genes", is_type=False)
timestamp_feature = ln.Feature.get(name="treatment_started_at", is_type=False)
query_protocol = params["query_protocol"]
start = datetime.fromisoformat(params["query_treatment_start"])
end = datetime.fromisoformat(params["query_treatment_end"])
```

### Look up one record (`uid_lookup`)

```python
ln.Record.filter(uid=uid).one_or_none()
```

### Look up one record with features (`uid_with_features`)

```python
ln.Record.filter(uid=uid).to_dataframe(include="features")
```

### Look up one record with features in a transaction (`uid_with_features_atomic`)

The same UID and feature export as `uid_with_features`, including transaction
entry, full result evaluation, and commit in the measured time.

```python
from django.db import transaction

with transaction.atomic(using=ln.Record.objects.db):
    ln.Record.filter(uid=uid).to_dataframe(include="features")
```

### Minimal SQL lookup of scalar features (`uid_with_features_raw`)

Fetch `(uid, feature_name, value)` tuples with one parameterized SQL statement
and no DataFrame construction. In the pinned LaminDB version, `RecordJson.value`
stores JSON directly: records do **not** link to the separate `JsonValue` table
used for artifact annotations. The third table here supplies feature names.

```sql
SELECT r.uid, f.name, rj.value
FROM lamindb_record r
JOIN lamindb_recordjson rj ON rj.record_id = r.id
JOIN lamindb_feature f ON f.id = rj.feature_id
WHERE r.uid = %s
```

The UID is passed separately as a bound parameter. All rows are fetched inside
the timer; the reported `value` counts distinct records, not feature rows. This
is a scalar-feature baseline: it returns the five scalar features, excluding
the supplier, gene, and molecule links included in the full feature export.

### Look up a batch with features (`uid_batch_with_features`)

```python
ln.Record.filter(uid__in=uids).to_dataframe(include="features")
```

### Filter by protocol (`interventions_by_protocol`)

```python
(
    ln.Record.filter(type=intervention, is_type=False)
    .filter(protocol=query_protocol)
    .order_by()
    .count()
)
```

### Filter by treatment window (`interventions_by_treatment_window`)

All five filter/join queries use `COUNT(*)` over the complete matching set.
They clear ordering and have no limit, UID-selection step or DataFrame export.
The time window includes `start` and excludes `end`. The returned `value` is the
match count, including zero for an empty set.

This measures filtering plus a small server-side count, without transferring all
matching records. Indexes remain available; a physical full-table scan is not
forced. `MAX` on an indexed column can be optimized to an ordered `LIMIT 1`, so
it would not guarantee evaluation of the complete matching set. See PostgreSQL's
[aggregate optimization](https://www.postgresql.org/docs/current/sql-createaggregate.html)
and [count behavior](https://www.postgresql.org/docs/current/functions-aggregate.html).

```python
(
    ln.Record.filter(type=intervention, is_type=False)
    .filter(treatment_started_at__gte=start, treatment_started_at__lt=end)
    .order_by()
    .count()
)
```

### Latest 100 by treatment timestamp (`recent_by_treatment_started_at`)

```python
list(
    ln.Record.filter(type=intervention, is_type=False).order_by(
        -timestamp_feature, "-uid"
    )[:100]
)
```

### Latest 100 by creation timestamp (`recent_by_created_at`)

```python
list(
    ln.Record.filter(type=intervention, is_type=False).order_by("-created_at", "-uid")[
        :100
    ]
)
```

### Latest 100 by datetime in `extra_data` (`recent_by_extra_data_treatment_started_at`)

```python
list(
    ln.Record.filter(type=intervention, is_type=False).order_by(
        "-extra_data__treatment_started_at", "-uid"
    )[:100]
)
```

This sorts a JSON key on the record itself, without an annotation-table join.
Like the feature sort, it uses native JSON-value ordering. All generated
timestamps use the same UTC offset and second precision, so their string order
matches chronological order. The descending UID breaks timestamp ties, giving
the same top 100 as `recent_by_treatment_started_at`.

### Count interventions linked to a gene (`interventions_by_gene`)

```python
(
    ln.Record.filter(type=intervention, is_type=False)
    .filter(gene_feature == gene)
    .order_by()
    .count()
)
```

### Count by gene, protocol, and treatment window (`interventions_by_gene_protocol_time`)

Count all interventions matching the configured gene, protocol and treatment-time
window together. This is a filter aggregate, with no feature export or sorting.

```python
(
    ln.Record.filter(type=intervention, is_type=False)
    .filter(
        gene_feature == gene,
        protocol=query_protocol,
        treatment_started_at__gte=start,
        treatment_started_at__lt=end,
    )
    .order_by()
    .count()
)
```

### Direct Django gene join (`interventions_by_gene_join`)

Select the same gene cohort as `interventions_by_gene` using Django's relation
joins directly. The feature and gene conditions share one join to `RecordRecord`.
Its `(record, feature, value)` uniqueness prevents duplicate interventions, so
neither `distinct()` nor a DataFrame is needed.

```python
from django.db.models import QuerySet

(
    QuerySet(model=ln.Record, using=ln.Record.objects.db)
    .filter(
        type=intervention,
        is_type=False,
        values_record__feature=gene_feature,
        values_record__value=gene,
    )
    .order_by()
    .count()
)
```

## Run

From the repository root, run locally with [example.yml](example.yml):

```sh
uv run python benchmarks/run_benchmark.py experiments/record_scalability/example.yml
```

Or run on Modal using the `Benchmarks` environment and its `lamin-benchmarks`
secret containing `LAMIN_API_KEY`:

```sh
uv run --with modal python -m modal run --env Benchmarks benchmarks/modal_benchmarks.py \
  --config experiments/record_scalability/example.yml --region eu-west
```

The default load instance is `laminlabs/lamindb-load-test`; results are tracked in
`laminlabs/lamindb-benchmarks`.

## Configuration

| Parameter | Default | Meaning |
| --- | --- | --- |
| `n_rows` | Required | Positive integer or strictly increasing nonempty list of positive integers; cumulative population targets |
| `n_repetitions` | `11` | Timed repetitions of every query at each milestone |
| `n_batch` | `20` | Number of UIDs in the batch lookup, capped by population |
| `random_seed` | `0` | Seed for synthetic values and reproducible UID sampling |
| `n_genes` | `100` | Gene catalog size; must be positive for the gene queries |
| `n_molecules` | `20` | Small-molecule catalog size |
| `genes_per_record_min`, `genes_per_record_max` | `3`, `5` | Inclusive number of gene links per intervention |
| `small_molecules_per_record_min`, `small_molecules_per_record_max` | `1`, `3` | Inclusive number of molecule links per intervention |
| `query_gene` | `gene_000` | Fixed target gene from the configured catalog |
| `query_protocol` | `protocol_B` | One of `protocol_A`, `protocol_B`, `protocol_C`, `protocol_D` |
| `query_treatment_start` | `"2025-01-01T00:00:00Z"` | Inclusive treatment-time lower bound |
| `query_treatment_end` | `"2025-07-01T00:00:00Z"` | Exclusive treatment-time upper bound |
| `existing_rows` | Omitted | Optional assertion of the detected starting population |

## Observation artifacts

Each milestone observation contains the following artifacts. Insertion timings
are cumulative from the start of the current execution, including earlier
milestones; query timings describe only the current milestone.

Each new observation has one combined table for successful query timings, plus
separate errors and coverage. Group rows by `query_name` to compare operations.
Insertion and diagnostic measurements retain their own tables.

| Artifact | Contents |
| --- | --- |
| `query_timings.parquet` | Successful timings for every query. Columns include query_name, repetition, attempt, query_attempt, latency_ms, value, sql_execute_count, sql_execute_ms, query parameters and population. |
| `query_errors.parquet` | Failed attempts with query/repetition/attempt identifiers, failed_latency_ms, error type/message, cause, SQLSTATE, retry wait, failure count, skipped flag and any connection-recovery error. Empty when no queries failed. |
| `query_status.parquet` | One row for every query, including zero-success queries: completed/skipped, requested/completed repetitions, failure count and total attempts. |
| `insert_batches.parquet` | Cumulative per-batch timings, outcomes, retries and full attempts_json history. |
| `insert.parquet` | Cumulative insertion latency and inserted intervention count. |
| `explain.parquet` | SQL, complete JSON/text plans, scan types, buffers and planning/execution times for available diagnostics. |
| `query_plans.html` | Python operations, the parameterized raw SQL string above its Python call, formatted captured SQL and readable text/JSON plans. Skipped queries are identified without replaying them. |
| `health.parquet` | Intervention, event and auxiliary-row totals, database size, active connections and cache-hit ratio. |
| `table_distribution.parquet` | Database table row counts, data/index sizes and dead/live-row estimates. |

`latency_ms` measures the successful attempt's complete operation, including
fetching and any DataFrame creation. Failed attempts, recovery, waits and local
checkpoint writes are excluded. `value` is a match count for filter aggregates,
or a returned-record count for lookups and sorting. Driver execute time includes
network waits. A query with no successful attempts has no timing rows, but always
has an error history and status row. Queries skipped after some successes retain
those samples. Retry attempts may warm caches; use failure/status columns when
interpreting latency summaries. Older observations retain their per-query files;
the analyses accept both layouts and do not rewrite historical measurements.

Plan collection uses `EXPLAIN (ANALYZE, VERBOSE, BUFFERS)` in both JSON and TEXT
formats. The text is the same format returned by Django's
[`QuerySet.explain(analyze=True, verbose=True, buffers=True)`](https://docs.djangoproject.com/en/5.2/ref/models/querysets/#explain).
Each captured data SELECT gets its own complete text plan in `statements_json`
and the HTML report. The formats are collected in separate diagnostic executions
outside the benchmark timers; aggregate plan timing uses only the JSON executions.
Plans for the atomic variant are also executed inside an atomic context.

Use the latest completed observation for a run's cumulative insertion history;
do not sum its overlapping insertion snapshots. Query timings and database
snapshots can be compared across milestones. The raw SQL lookup returns scalar
features only, while full feature exports also fetch related records. Driver
execute time includes network waits; EXPLAIN server time does not describe the
complete Python operation. The table distribution's dead/live-row ratio is an
estimate, not measured physical bloat.

Each published observation includes a `README.md` file guide that becomes its
record notes. It lists only files actually produced, so missing optional
diagnostics are not advertised. `README.md` and `manifest.yml` supply notes and
record fields; they are not uploaded as measurement artifacts.

## Analysis records

Analyses read the completed observations belonging to one selected run record.
They are separate executions and do not rerun the benchmark queries. Analyses
use successful timing rows only and expose skipped status, failure counts and
requested repetition counts. Partial samples require a matching status record;
missing data is not silently accepted. A query with no successful samples is
omitted from plots but remains visible in the observation status/error tables.

| Analysis | Outputs explain |
| --- | --- |
| `query_latency` | Latency distributions by query and population, including first-call and warm-call statistics. |
| `query_time_breakdown` | Driver execute-call time and the remaining end-to-end latency. |
| `insert_batch_latency` | Per-batch insertion latency using the latest cumulative insertion snapshot. |
| `database_growth` | Database/table row and storage growth across milestones. |

Each analysis record's `artifact` field links a derived `.parquet` table and the
same plot in `.svg` and `.png` formats. Database growth also produces
`tables.html` for interactive per-table inspection and `table_review.parquet` for
its review summary. The record notes explain the calculation and link the source
benchmark run record, source execution, and analysis execution.

## Offline checks

These regression tests use an in-memory Django database and stub the Lamin SDK;
they do not connect to or write to a LaminDB instance:

```sh
.venv/bin/python -m unittest discover -s experiments/record_scalability/tests -v
```
