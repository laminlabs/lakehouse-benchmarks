"""File guides for the notes of published record-scalability observations."""

QUERY_DESCRIPTIONS = {
    "uid_lookup": "One record by UID, without exporting features.",
    "uid_with_features": "One record by UID with all features exported to a DataFrame.",
    "uid_with_features_atomic": "The same feature export inside a Django transaction, including transaction entry and commit.",
    "uid_with_features_raw": "One parameterized SQL join returning scalar JSON features as tuples; linked records are excluded.",
    "uid_batch_with_features": "Up to n_batch sampled UIDs with all features exported.",
    "recent_by_created_at": "Latest 100 by the native created_at field.",
    "recent_by_extra_data_treatment_started_at": "Latest 100 by the timestamp in extra_data, without a feature join.",
    "recent_by_treatment_started_at": "Latest 100 by the timestamp feature; identical UTC timestamps and UID tie-breaking to extra_data.",
    "interventions_by_protocol": "Count all interventions matching the configured protocol.",
    "interventions_by_treatment_window": "Count all interventions in the treatment window (inclusive start, exclusive end).",
    "interventions_by_gene": "Count all interventions linked to the gene using the Lamin feature filter.",
    "interventions_by_gene_join": "Count the same gene matches through a direct Django join.",
    "interventions_by_gene_protocol_time": "Count all interventions matching the gene, protocol and treatment window together.",
}

FILE_GROUPS = {
    "Query timings, failures and coverage": {
        "query_timings.parquet": "Successful attempts for every query in one table. Group by query_name; repetition identifies the successful repetition, attempt its attempt number, and query_attempt the execution number across repetitions. latency_ms excludes failed attempts, recovery, retry waits and checkpoint writes.",
        "query_errors.parquet": "One row per failed attempt: query_name, repetition, attempt, query_attempt, failed_latency_ms, error type/message, cause, SQLSTATE where available, retry_wait_ms, failure_count and skipped. Empty when no timed query failed.",
        "query_status.parquet": "One row per query: completed or skipped, requested/completed repetitions, failures and total attempts. Includes queries with no successful timings. Five failures at a milestone skip the remaining repetitions and diagnostic replay.",
    },
    "Insertion timings and failures": {
        "insert.parquet": "One cumulative insertion summary: latency, inserted count, throughput and available write-event statistics for this execution.",
        "insert_batches.parquet": "One row per insertion batch: size, population before/after, success, latency, save time, retry waits and counts, last error and SQLSTATE. attempts_json retains every attempt, including failures followed by success. The fifth failed attempt stops the run.",
    },
    "SQL and execution plans": {
        "query_plans.html": "Python operations, the raw SQL string above its Python call, query parameters, captured SQL, full EXPLAIN ANALYZE VERBOSE text and JSON plans. Skipped queries have an explicit notice.",
        "explain.parquet": "Structured diagnostics by source_query: SQL, complete text and JSON plans, per-statement details in statements_json, scan types, buffers and planning/execution times. Skipped queries have no plan rows.",
    },
    "Database size and health": {
        "health.parquet": "One snapshot: intervention count, event and auxiliary-row totals, database size, active connections, cache-hit ratio and available insertion summaries.",
        "table_distribution.parquet": "One row per captured record-related or write-event table: row count, table/index/total bytes and a dead/live-row estimate (not physical bloat).",
    },
}


def observation_notes(
    n_rows: int, starting_rows: int, filenames: set[str], *, query_statuses=None
) -> str:
    """Describe only files actually produced for this milestone."""
    parts = [
        f"# Observation at {n_rows:,} interventions",
        (
            f"One completed population milestone from a benchmark execution that "
            f"started with {starting_rows:,} interventions. The **experiment_run** "
            "field links to the parent run; the **artifact** field and Artifacts tab "
            "contain this observation's files. Derived plots and summaries are "
            "separate records under the experiment's **analysis** sub-record."
        ),
        (
            "All successful query timings share **query_timings.parquet**, grouped by "
            "query_name. `value` is the number of matching records for COUNT filters, "
            "or the number returned by lookup/sorting queries. `sql_execute_count` / "
            "`sql_execute_ms` describe driver execute calls, including network waits. "
            "Full fetching and any DataFrame construction are included in latency. "
            "Filters count the complete matching set without ORDER BY or LIMIT; "
            "the database can still use indexes. Sorting queries retain their top-100 limit."
        ),
    ]
    if query_statuses is not None:
        skipped = [
            row["query_name"] for row in query_statuses if row["status"] == "skipped"
        ]
        failures = sum(row["failure_count"] for row in query_statuses)
        parts.append(
            f"Query coverage: **{len(query_statuses) - len(skipped)} completed, "
            f"{len(skipped)} skipped; {failures} failed attempts**. "
            + (
                "Skipped queries: " + ", ".join(f"`{name}`" for name in skipped) + ". "
                if skipped
                else ""
            )
            + "See query_status.parquet for repetition coverage and query_errors.parquet for reasons."
        )
    if "query_timings.parquet" in filenames:
        parts.extend(
            [
                "## Query names",
                "| query_name | Operation |\n| --- | --- |\n"
                + "\n".join(
                    f"| `{name}` | {description} |"
                    for name, description in QUERY_DESCRIPTIONS.items()
                ),
            ]
        )
    if "query_plans.html" in filenames:
        parts.append(
            "Start with **query_plans.html** to inspect the operations and SQL."
        )
    for group, files in FILE_GROUPS.items():
        available = {
            name: description
            for name, description in files.items()
            if name in filenames
        }
        if available:
            parts.extend(
                [
                    f"## {group}",
                    "| File | What it contains |\n| --- | --- |\n"
                    + "\n".join(
                        f"| `{name}` | {description} |"
                        for name, description in available.items()
                    ),
                ]
            )
    parts.extend(
        [
            "## Reading these measurements",
            (
                "Query timings and database snapshots describe this milestone. "
                "Failures and waits are excluded from successful-latency summaries; retries may "
                "warm caches, and skipped queries may have fewer repetitions or no timing rows. "
                "Insertion tables are cumulative from this execution's starting "
                "population: use the latest completed observation for its insertion "
                "history, rather than summing overlapping snapshots. Insertion "
                "latency includes populating extra_data and any retry waits. A "
                "batch stops the run on its fifth failed attempt (at most four retries). "
                "Each query type also has a five-failure budget per milestone, shared across "
                "repetitions and reset at the next milestone. Successful repetitions are retained. "
                "Retry waits are 1, 2, 4 and 8 seconds. Query failures do not stop later queries "
                "or milestones; a successful run can therefore contain skipped queries."
            ),
            (
                "EXPLAIN diagnostics run outside the query timers. JSON and text "
                "plans come from separate executions; aggregate server timing uses "
                "the JSON plans only. It is not the same measurement as end-to-end "
                "latency or driver execute time. A logical lookup may issue several "
                "SQL statements. Fallback record-filter plans and unavailable "
                "diagnostics are identified in the report."
            ),
            "Only files produced for this observation are listed above.",
        ]
    )
    return "\n\n".join(parts) + "\n"
