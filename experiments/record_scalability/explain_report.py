"""Render captured SQL and matching plans as a browser-readable HTML artifact."""

from __future__ import annotations

import json
from html import escape

import sqlparse

LOOKUP_CALLS = {
    "interventions_by_gene_protocol_time": (
        "(ln.Record.filter(type=intervention, is_type=False)\n"
        '    .filter(gene_feature == gene, protocol=query_settings["query_protocol"],\n'
        "            treatment_started_at__gte=start, treatment_started_at__lt=end)\n"
        "    .order_by().count())"
    ),
    "uid_lookup": "ln.Record.filter(uid=uid).one_or_none()",
    "uid_with_features": 'ln.Record.filter(uid=uid).to_dataframe(include="features")',
    "uid_with_features_atomic": (
        "with transaction.atomic(using=ln.Record.objects.db):\n"
        '    ln.Record.filter(uid=uid).to_dataframe(include="features")'
    ),
    "uid_with_features_raw": (
        "# One parameterized SQL query; scalar JSON features only.\n"
        "with connections[ln.Record.objects.db].cursor() as cursor:\n"
        "    cursor.execute(sql, [uid])\n"
        "    values = cursor.fetchall()"
    ),
    "uid_batch_with_features": 'ln.Record.filter(uid__in=uids).to_dataframe(include="features")',
    "interventions_by_protocol": (
        "(ln.Record.filter(type=intervention, is_type=False)\n"
        '    .filter(protocol=query_settings["query_protocol"])\n'
        "    .order_by().count())"
    ),
    "interventions_by_treatment_window": (
        "(ln.Record.filter(type=intervention, is_type=False)\n"
        "    .filter(treatment_started_at__gte=start, treatment_started_at__lt=end)\n"
        "    .order_by().count())"
    ),
    "interventions_by_gene_join": (
        "(QuerySet(model=ln.Record, using=ln.Record.objects.db).filter(\n"
        "    type=intervention, is_type=False,\n"
        "    values_record__feature=gene_feature, values_record__value=gene)\n"
        "    .order_by().count())"
    ),
    "recent_by_treatment_started_at": (
        "list(ln.Record.filter(type=intervention, is_type=False)\n"
        '    .order_by(-timestamp_feature, "-uid")[:100])\n'
        '# timestamp_feature = ln.Feature.get(name="treatment_started_at")'
    ),
    "recent_by_created_at": (
        "list(ln.Record.filter(type=intervention, is_type=False)\n"
        '    .order_by("-created_at", "-uid")[:100])'
    ),
    "recent_by_extra_data_treatment_started_at": (
        "list(ln.Record.filter(type=intervention, is_type=False)\n"
        '    .order_by("-extra_data__treatment_started_at", "-uid")[:100])'
    ),
    "interventions_by_gene": (
        "(ln.Record.filter(type=intervention, is_type=False).filter(gene_feature == gene)\n"
        "    .order_by().count())"
    ),
}


def _code(value: str, language: str) -> str:
    return f'<pre><code class="language-{language}">{escape(value)}</code></pre>'


def render_explain_report(queries: list[dict], n_rows: int) -> str:
    parts = [
        (
            '<!doctype html><html lang="en"><head><meta charset="utf-8">'
            '<meta name="viewport" content="width=device-width, initial-scale=1">'
            "<title>SQL queries and execution plans</title><style>"
            "body{font:15px/1.6 system-ui,sans-serif;color:#172b45;max-width:1100px;margin:32px auto;padding:0 24px}"
            "h1,h2,h3{line-height:1.25}section{border-top:1px solid #dbe3ed;margin-top:32px;padding-top:16px}"
            "pre{background:#f2f5f9;border:1px solid #dbe3ed;border-radius:8px;padding:16px;overflow:auto}"
            "code{font:13px/1.55 ui-monospace,monospace}summary{cursor:pointer;font-weight:600}"
            "nav a{margin-right:20px}a{color:#3266a8}</style></head><body>"
        ),
        "<h1>SQL queries and execution plans</h1>",
        f"<p>Population: <strong>{n_rows:,} intervention records</strong>.</p>",
        (
            "<p>These data SELECT statements were captured by replaying "
            "each lookup after its timed repetitions. Each statement is paired with "
            "its PostgreSQL EXPLAIN ANALYZE VERBOSE plan, including buffer statistics. "
            "Both JSON and the text output equivalent to Django's "
            "explain(analyze=True, verbose=True, buffers=True) are saved. "
            "These formats are collected in separate executions. "
            "Diagnostic replays are outside the lookup latency measurements. Queries skipped after five failures are not replayed; see query_errors.parquet and query_status.parquet.</p>"
        ),
        (
            "<p>The benchmark queries are Python API operations, not necessarily "
            "single SQL statements. Feature inclusion can issue additional SELECTs "
            "to discover feature annotations and fetch values and linked records. "
            "Each section below shows one diagnostic replay of that operation; "
            "the timed repetitions are not repeated in this report. Statements run "
            "separately, inside an atomic context for the atomic lookup. The EXPLAIN "
            "table sums JSON plan execution times; the "
            "query_timings table times successful attempts of the complete Python operation. Authentication "
            "token calls and transaction-control statements are excluded.</p>"
        ),
        "<nav>"
        + " ".join(
            f'<a href="#query-{index}">{escape(query["query_name"])}</a>'
            for index, query in enumerate(queries)
        )
        + "</nav>",
    ]
    for query_index, query in enumerate(queries):
        parts.append(
            f'<section id="query-{query_index}"><h2>{escape(query["query_name"])}</h2>'
        )
        if query.get("raw_sql"):
            parts.extend(
                [
                    "<h3>Raw SQL string (sql)</h3>",
                    _code(
                        sqlparse.format(
                            query["raw_sql"], reindent=True, keyword_case="upper"
                        ),
                        "sql",
                    ),
                    "<p>The %s placeholder is bound to uid by cursor.execute below.</p>",
                ]
            )
        if query["query_name"] in LOOKUP_CALLS:
            parts.extend(
                [
                    "<h3>Python operation</h3>",
                    _code(LOOKUP_CALLS[query["query_name"]], "python"),
                ]
            )
        if query.get("parameters"):
            parts.extend(
                [
                    "<p>Query parameters (resolved before timing):</p>",
                    _code(json.dumps(query["parameters"], indent=2), "json"),
                ]
            )
        if query.get("error"):
            parts.extend(
                [
                    "<p>Query skipped:</p>"
                    if query.get("skipped")
                    else "<p>Diagnostic collection failed:</p>",
                    _code(query["error"], "text"),
                    "</section>",
                ]
            )
            continue
        captured = sum(
            statement["source"] == "lookup" for statement in query["statements"]
        )
        parts.append(
            f"<p>Captured SQL statements for this logical lookup: <strong>{captured}</strong>.</p>"
        )
        parts.append("<h3>Complete SQL query list</h3>")
        statements = [
            statement["sql"]
            for statement in query["statements"]
            if statement["sql"] is not None
        ]
        if statements:
            sql = "\n\n".join(
                f"-- Statement {index}\n{sqlparse.format(statement, reindent=True, keyword_case='upper', wrap_after=100)};"
                for index, statement in enumerate(statements, start=1)
            )
            parts.append(_code(sql, "sql"))
        else:
            parts.append("<p>No SQL statements could be captured.</p>")
        parts.append(
            '<details class="execution-plans"><summary>Execution plans</summary>'
        )
        for index, statement in enumerate(query["statements"], start=1):
            parts.append(f"<h4>Statement {index}</h4>")
            if statement["source"] == "record_filter":
                parts.append(
                    "<p>Fallback record-filter plan; this is not the complete lookup. "
                    "The corresponding SQL could not be captured.</p>"
                )
            if statement.get("explain_text"):
                parts.extend(
                    [
                        "<h5>EXPLAIN ANALYZE VERBOSE (text)</h5>",
                        _code(statement["explain_text"], "text"),
                    ]
                )
            else:
                parts.append("<p>Text EXPLAIN was unavailable for this statement.</p>")
            if statement["plan"] is None:
                parts.append(
                    "<p>EXPLAIN was unavailable for this captured statement.</p>"
                )
            else:
                parts.extend(
                    [
                        "<details><summary>Structured execution plan (JSON)</summary>",
                        _code(json.dumps(statement["plan"], indent=2), "json"),
                        "</details>",
                    ]
                )
        parts.append("</details></section>")
    return "\n".join([*parts, "</body></html>"]) + "\n"
