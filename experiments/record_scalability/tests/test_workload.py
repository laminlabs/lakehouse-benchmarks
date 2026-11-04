"""Run with python -m unittest discover -s experiments/record_scalability/tests."""

from __future__ import annotations

import importlib.util
import io
import json
import os
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import django
import pandas as pd
from django.conf import settings
from django.db import OperationalError, connection, transaction
from django.test.utils import CaptureQueriesContext

from benchmarks.measurements import RESULTS_DIR_ENV

if not settings.configured:
    settings.configure(
        DATABASES={
            "default": {"ENGINE": "django.db.backends.sqlite3", "NAME": ":memory:"}
        },
        INSTALLED_APPS=["experiments.record_scalability.tests"],
        USE_TZ=True,
    )
elif settings.DATABASES["default"] != {
    "ENGINE": "django.db.backends.sqlite3",
    "NAME": ":memory:",
}:
    raise RuntimeError("Run offline record scalability tests in a fresh Python process")
django.setup()

from experiments.record_scalability.explain_report import render_explain_report
from experiments.record_scalability.tests.models import (
    Feature,
    Record,
    RecordJson,
    RecordRecord,
)

ROOT = Path(__file__).resolve().parents[1]
LAMIN = SimpleNamespace(Record=Record, Feature=Feature)
TREATMENT_STARTED_AT = datetime(2025, 1, 2, 3, 4, 5, tzinfo=UTC)


def load_module(name, filename):
    spec = importlib.util.spec_from_file_location(name, ROOT / filename)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# Loading the real SDK would auto-connect to the developer's configured instance.
with patch.dict(sys.modules, {"lamindb": LAMIN}):
    observe = load_module("offline_record_observe", "observe.py")
    with patch.dict(sys.modules, {"experiments.record_scalability.observe": observe}):
        run = load_module("offline_record_run", "run.py")


class DatabaseTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with connection.schema_editor() as editor:
            for model in (Record, Feature, RecordJson, RecordRecord):
                editor.create_model(model)

    @classmethod
    def tearDownClass(cls):
        with connection.schema_editor() as editor:
            for model in (RecordRecord, RecordJson, Feature, Record):
                editor.delete_model(model)

    def setUp(self):
        Record.objects.all().delete()
        Feature.objects.all().delete()
        self.intervention = Record.objects.create(
            uid="type", name="Intervention", is_type=True
        )
        self.stdout = redirect_stdout(io.StringIO())
        self.stdout.__enter__()
        self.addCleanup(self.stdout.__exit__, None, None, None)

    def test_four_failures_rollback_then_fifth_attempt_succeeds(self):
        attempts = []
        calls = 0
        driver_error = Exception("deadlock detail")
        driver_error.sqlstate = "40P01"

        def save():
            nonlocal calls
            calls += 1
            record = Record.objects.create(uid="inserted", name="inserted")
            if calls <= 4:
                raise OperationalError("deadlock detected") from driver_error
            return [record]

        with (
            patch.object(Record, "from_dataframe", create=True) as build,
            patch.object(run.time, "sleep") as sleep,
        ):
            build.return_value.save.side_effect = save
            run._save_batch(
                self.intervention,
                [{"name": "inserted", "treatment_started_at": TREATMENT_STARTED_AT}],
                attempts,
            )

        self.assertEqual(build.call_count, 5)
        self.assertEqual(Record.objects.filter(uid="inserted").count(), 1)
        self.assertEqual([a["succeeded"] for a in attempts], [False] * 4 + [True])
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [1, 2, 4, 8])
        self.assertEqual(attempts[0]["sqlstate"], "40P01")
        self.assertEqual(attempts[0]["error_type"], "OperationalError")
        self.assertEqual(attempts[0]["cause_message"], "deadlock detail")
        self.assertEqual(attempts[-1]["retry_wait_ms"], 0)

    def test_exhausted_failure_is_saved_and_reraised(self):
        batches = []

        def save():
            Record.objects.create(uid="partial", name="partial")
            raise ValueError("invalid feature value")

        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {RESULTS_DIR_ENV: directory}),
            patch.object(Record, "from_dataframe", create=True) as build,
            patch.object(run, "_row", return_value={"name": "partial"}),
            patch.object(run.time, "sleep") as sleep,
        ):
            build.return_value.save.side_effect = save
            with self.assertRaisesRegex(ValueError, "invalid feature value"):
                run._insert_rows(self.intervention, {}, 1, {"random_seed": 0}, batches)
            saved = pd.read_parquet(Path(directory) / "insert_batches.parquet").iloc[0]

        self.assertFalse(Record.objects.filter(uid="partial").exists())
        self.assertFalse(saved["succeeded"])
        self.assertEqual(saved["records_after"], 0)
        self.assertEqual(saved["retry_count"], 4)
        self.assertEqual(saved["failure_count"], 5)
        self.assertEqual(saved["last_error_message"], "invalid feature value")
        self.assertEqual(len(json.loads(saved["attempts_json"])), 5)
        self.assertEqual(sleep.call_count, 4)

    def test_recovered_batch_keeps_failure_reason_and_resets_retry_budget(self):
        batches = []
        calls = 0

        def save():
            nonlocal calls
            calls += 1
            if calls % 2:
                raise RuntimeError("temporary error")
            return [Record.objects.create(uid=f"inserted-{calls}", name="example")]

        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {RESULTS_DIR_ENV: directory}),
            patch.object(Record, "from_dataframe", create=True) as build,
            patch.object(
                run,
                "_row",
                return_value={
                    "name": "example",
                    "treatment_started_at": TREATMENT_STARTED_AT,
                },
            ),
            patch.object(run, "BATCH_SIZE", 1),
            patch.object(run.time, "sleep"),
        ):
            build.return_value.save.side_effect = save
            created = run._insert_rows(
                self.intervention, {}, 2, {"random_seed": 0}, batches
            )
            saved = pd.read_parquet(Path(directory) / "insert_batches.parquet")
        self.assertEqual(created, 2)
        self.assertTrue(saved["succeeded"].all())
        self.assertEqual(saved["last_error_message"].tolist(), ["temporary error"] * 2)
        self.assertEqual(saved["retry_count"].tolist(), [1, 1])
        self.assertEqual(saved["records_after"].tolist(), [1, 2])

    def test_extra_data_timestamp_is_saved_atomically_and_preserves_other_keys(self):
        def save():
            self.assertTrue(connection.in_atomic_block)
            return [
                Record.objects.create(
                    uid="extra", name="extra", extra_data={"other": "preserved"}
                )
            ]

        with patch.object(Record, "from_dataframe", create=True) as build:
            build.return_value.save.side_effect = save
            run._save_batch(
                self.intervention,
                [{"treatment_started_at": TREATMENT_STARTED_AT}],
                [],
            )
        self.assertEqual(
            Record.objects.get(uid="extra").extra_data,
            {
                "other": "preserved",
                "treatment_started_at": "2025-01-02T03:04:05+00:00",
            },
        )

    def test_extra_data_update_failure_rolls_back_the_insert_and_is_retried(self):
        def save():
            return [Record.objects.create(uid="extra", name="extra")]

        attempts = []
        with (
            patch.object(Record, "from_dataframe", create=True) as build,
            patch.object(run.time, "sleep"),
            patch.object(
                django.db.models.QuerySet,
                "bulk_update",
                side_effect=OperationalError("extra_data update failed"),
            ),
        ):
            build.return_value.save.side_effect = save
            with self.assertRaisesRegex(OperationalError, "extra_data update failed"):
                run._save_batch(
                    self.intervention,
                    [{"treatment_started_at": TREATMENT_STARTED_AT}],
                    attempts,
                )
        self.assertEqual(len(attempts), 5)
        self.assertFalse(Record.objects.filter(uid="extra").exists())
        self.assertTrue(
            all(a["error_message"] == "extra_data update failed" for a in attempts)
        )

    def test_extra_data_sort_matches_feature_sort_without_a_join(self):
        feature = Feature.objects.create(name="treatment_started_at")
        for index in range(105):
            timestamp = (
                TREATMENT_STARTED_AT + timedelta(days=(index * 17) % 53)
            ).isoformat()
            record = Record.objects.create(
                uid=f"record-{index:03d}",
                name="intervention",
                type=self.intervention,
                extra_data={"treatment_started_at": timestamp},
            )
            RecordJson.objects.create(record=record, feature=feature, value=timestamp)
        Record.objects.create(
            uid="unrelated",
            name="unrelated",
            extra_data={"treatment_started_at": "2030-01-01T00:00:00+00:00"},
        )
        with (
            patch.object(
                Record, "filter", create=True, side_effect=Record.objects.filter
            ),
            CaptureQueriesContext(connection) as captured,
        ):
            count = run._lookup(
                "recent_by_extra_data_treatment_started_at",
                [],
                intervention=self.intervention,
            )
        self.assertEqual(count, 100)
        self.assertEqual(len(captured), 1)
        sql = captured[0]["sql"]
        self.assertNotIn("JOIN", sql)
        with connection.cursor() as cursor:
            cursor.execute(sql)
            uid_index = [column[0] for column in cursor.description].index("uid")
            actual = [row[uid_index] for row in cursor.fetchall()]
        expected = list(
            Record.objects.filter(type=self.intervention, values_json__feature=feature)
            .order_by("-values_json__value", "-uid")
            .values_list("uid", flat=True)[:100]
        )
        self.assertEqual(actual, expected)

    def test_resume_rejects_missing_or_different_extra_data_timestamps(self):
        feature = Feature.objects.create(name="treatment_started_at")
        record = Record.objects.create(uid="old", name="old", type=self.intervention)
        timestamp = TREATMENT_STARTED_AT.isoformat()
        RecordJson.objects.create(record=record, feature=feature, value=timestamp)
        with patch.object(
            Record, "filter", create=True, side_effect=Record.objects.filter
        ):
            for extra_data in (
                None,
                {},
                {"treatment_started_at": None},
                {"treatment_started_at": "wrong"},
            ):
                Record.objects.filter(pk=record.pk).update(extra_data=extra_data)
                with (
                    self.subTest(extra_data=extra_data),
                    self.assertRaisesRegex(ValueError, "backfill"),
                ):
                    run._validate_treatment_timestamps(self.intervention, feature, 1)

    def test_keyboard_interrupt_is_not_retried(self):
        with (
            patch.object(Record, "from_dataframe", create=True) as build,
            patch.object(run.time, "sleep") as sleep,
        ):
            build.side_effect = KeyboardInterrupt
            with self.assertRaises(KeyboardInterrupt):
                run._save_batch(self.intervention, [], [])
        sleep.assert_not_called()

    def test_atomic_lookup_evaluates_features_inside_transaction(self):
        query = MagicMock()

        def export(**kwargs):
            self.assertTrue(connection.in_atomic_block)
            self.assertEqual(kwargs, {"include": "features"})
            return ["record"]

        query.to_dataframe.side_effect = export
        with patch.object(
            Record, "filter", create=True, return_value=query
        ) as filter_records:
            self.assertEqual(run._lookup("uid_with_features_atomic", ["chosen"]), 1)
        filter_records.assert_called_once_with(uid="chosen")
        self.assertFalse(connection.in_atomic_block)

    def test_django_gene_join_returns_only_matching_type_and_feature_in_one_query(self):
        gene = Record.objects.create(uid="gene", name="gene_000")
        genes = Feature.objects.create(name="genes")
        supplier = Feature.objects.create(name="supplier")
        match = Record.objects.create(uid="match", name="match", type=self.intervention)
        wrong_feature = Record.objects.create(
            uid="wrong-feature", name="other", type=self.intervention
        )
        wrong_type = Record.objects.create(uid="wrong-type", name="other")
        for record, feature in (
            (match, genes),
            (wrong_feature, supplier),
            (wrong_type, genes),
        ):
            RecordRecord.objects.create(record=record, feature=feature, value=gene)
        for index in range(105):
            host = Record.objects.create(
                uid=f"match-{index}", name="match", type=self.intervention
            )
            RecordRecord.objects.create(record=host, feature=genes, value=gene)
        with CaptureQueriesContext(connection) as captured:
            count = run._lookup(
                run.JOIN_QUERY,
                [],
                intervention=self.intervention,
                gene=gene,
                gene_feature=genes,
            )
        self.assertEqual(count, 106)
        self.assertEqual(len(captured), 1)
        self.assertIn("INNER JOIN", captured[0]["sql"])
        self.assertIn("COUNT(*)", captured[0]["sql"])
        self.assertNotIn("LIMIT", captured[0]["sql"])
        self.assertNotIn("ORDER BY", captured[0]["sql"])

    def test_raw_uid_join_fetches_scalar_values_and_parameterizes_uid(self):
        record = Record.objects.create(
            uid="chosen", name="chosen", type=self.intervention
        )
        other = Record.objects.create(uid="other", name="other", type=self.intervention)
        dose = Feature.objects.create(name="dose")
        protocol = Feature.objects.create(name="protocol")
        for host, feature, value in (
            (record, dose, "1 uM"),
            (record, protocol, "protocol_B"),
            (other, dose, "2 uM"),
        ):
            RecordJson.objects.create(record=host, feature=feature, value=value)
        with connection.cursor() as cursor:
            cursor.execute(run._raw_uid_features_sql(), [record.uid])
            rows = cursor.fetchall()
        self.assertEqual(
            {(uid, name, json.loads(value)) for uid, name, value in rows},
            {("chosen", "dose", "1 uM"), ("chosen", "protocol", "protocol_B")},
        )
        with CaptureQueriesContext(connection) as captured:
            self.assertEqual(run._lookup("uid_with_features_raw", [record.uid]), 1)
        self.assertEqual(len(captured), 1)
        self.assertEqual(captured[0]["sql"].count("JOIN"), 2)
        self.assertEqual(run._lookup("uid_with_features_raw", ["' OR 1=1 --"]), 0)

    def test_simple_filters_do_not_use_uid_selection_or_dataframe_export(self):
        query_settings = run.query_parameters({})
        bounds = tuple(
            run.parse_timestamp(query_settings[key])
            for key in ("query_treatment_start", "query_treatment_end")
        )
        for name, expected in (
            ("interventions_by_protocol", {"protocol": "protocol_B"}),
            (
                "interventions_by_treatment_window",
                {
                    "treatment_started_at__gte": bounds[0],
                    "treatment_started_at__lt": bounds[1],
                },
            ),
        ):
            with self.subTest(name=name):
                query = MagicMock()
                query.filter.return_value = query
                query.order_by.return_value.count.return_value = 205
                with patch.object(
                    Record, "filter", create=True, return_value=query
                ) as filter_records:
                    self.assertEqual(
                        run._lookup(
                            name,
                            [],
                            intervention=self.intervention,
                            query_settings=query_settings,
                            query_bounds=bounds,
                        ),
                        205,
                    )
                query.order_by.assert_called_once_with()
                query.order_by.return_value.count.assert_called_once_with()
                query.order_by.return_value.__getitem__.assert_not_called()
                filter_records.assert_called_once_with(
                    type=self.intervention, is_type=False
                )
                query.filter.assert_called_once_with(**expected)
                query.to_dataframe.assert_not_called()
                query.values_list.assert_not_called()


class QueryLoopTests(unittest.TestCase):
    def test_failed_type_is_checkpointed_and_skipped_without_stopping_other_types(self):
        gene = SimpleNamespace(name="gene_000", uid="gene")
        query = MagicMock()
        query.one_or_none.return_value = gene
        query.order_by.return_value.values_list.return_value = ["one", "two"]

        def lookup(name, *args, **kwargs):
            if name == "uid_lookup":
                raise OperationalError("query unavailable")
            return 10

        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {RESULTS_DIR_ENV: directory}),
            patch.object(Record, "filter", create=True, return_value=query),
            patch.object(Feature, "get", create=True, return_value=object()),
            patch.object(run, "ensure_type", return_value=object()),
            patch.object(run, "ensure_feature", return_value=object()),
            patch.object(run, "_lookup", side_effect=lookup),
            patch.object(
                run,
                "profile_lookup",
                side_effect=lambda fn: (
                    fn(),
                    {"sql_execute_count": 1, "sql_execute_ms": 0.0},
                ),
            ),
            patch.object(run, "_record_explain") as explain,
            patch.object(run, "_record_database"),
            patch("experiments.record_scalability.query_timing.time.sleep"),
            redirect_stdout(io.StringIO()),
        ):
            statuses = run.query_at({"n_rows": 100, "n_repetitions": 2})
            timings = pd.read_parquet(Path(directory) / "query_timings.parquet")
            errors = pd.read_parquet(Path(directory) / "query_errors.parquet")
            status = pd.read_parquet(
                Path(directory) / "query_status.parquet"
            ).set_index("query_name")
            self.assertEqual(
                {p.name for p in Path(directory).glob("*.parquet")},
                {
                    "query_timings.parquet",
                    "query_errors.parquet",
                    "query_status.parquet",
                },
            )
        self.assertEqual(len(statuses), 13)
        self.assertEqual(len(timings), 24)
        self.assertEqual(timings["query_name"].nunique(), 12)
        self.assertEqual(len(errors), 5)
        self.assertTrue(errors["error_message"].eq("query unavailable").all())
        self.assertTrue(errors.iloc[-1]["skipped"])
        self.assertEqual(status.loc["uid_lookup", "completed_repetitions"], 0)
        self.assertEqual(status.loc["uid_lookup", "status"], "skipped")
        self.assertTrue(status.drop("uid_lookup")["status"].eq("completed").all())
        self.assertEqual(explain.call_args.kwargs["skipped_queries"], {"uid_lookup"})


class ExplainTests(unittest.TestCase):
    def test_skipped_query_is_reported_without_replaying_it(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {RESULTS_DIR_ENV: directory}),
            patch.object(run, "explain_lookup") as explain,
        ):
            run._record_explain(
                {"uid_lookup": ["x"]}, 100, "prefix", {}, skipped_queries={"uid_lookup"}
            )
            report = (Path(directory) / "query_plans.html").read_text()
        explain.assert_not_called()
        self.assertIn("Query skipped", report)
        self.assertIn("five timed-query failures", report)

    def test_text_explain_keeps_every_line_and_verbose_options(self):
        cursor = MagicMock()
        cursor.__enter__.return_value = cursor
        cursor.fetchall.return_value = [
            ("Index Scan",),
            ("  Output: uid",),
            ("Execution Time: 1 ms",),
        ]
        with patch.object(observe, "_cursor", return_value=cursor):
            text = observe._explain_sql(
                "SELECT * FROM records WHERE name LIKE 'prefix%'", format="text"
            )
        self.assertEqual(text, "Index Scan\n  Output: uid\nExecution Time: 1 ms")
        self.assertIn(
            "EXPLAIN (ANALYZE, VERBOSE, BUFFERS, FORMAT TEXT)",
            cursor.execute.call_args.args[0],
        )

    def test_failed_explain_rolls_back_its_savepoint_in_atomic_lookup(self):
        with transaction.atomic(), CaptureQueriesContext(connection) as captured:
            # SQLite rejects these PostgreSQL EXPLAIN options, exercising the
            # same exception path without needing a PostgreSQL service.
            self.assertIsNone(observe._explain_sql("SELECT 1"))
            with connection.cursor() as cursor:
                cursor.execute("SELECT 1")
                self.assertEqual(cursor.fetchone(), (1,))
        self.assertTrue(
            any("ROLLBACK TO SAVEPOINT" in item["sql"] for item in captured)
        )

    def test_json_and_text_plans_are_saved_without_double_counting_timings(self):
        plan = {"Plan": {"Node Type": "Index Scan"}, "Execution Time": 2.0}
        with (
            patch.object(
                observe, "_record_selects", return_value=["SELECT 1", "SELECT 2"]
            ),
            patch.object(
                observe,
                "_explain_sql",
                side_effect=[plan, "plan one", plan, "plan two"],
            ),
        ):
            facts = observe.explain_lookup("uid_with_features", ["uid"], lambda: None)
        self.assertEqual(facts["n_statements"], 2)
        self.assertEqual(facts["execution_time_ms"], 4.0)
        self.assertIn("plan one", facts["explain_text"])
        self.assertIn("plan two", facts["explain_text"])
        self.assertEqual(facts["statements"][1]["explain_text"], "plan two")

    def test_django_fallback_requests_analyze_and_verbose_text(self):
        query = MagicMock()
        query.explain.return_value = "rendered plan"
        with patch.object(Record, "filter", create=True, return_value=query):
            self.assertEqual(
                observe._explain_queryset("uid_lookup", ["uid"], format="text"),
                "rendered plan",
            )
        query.explain.assert_called_once_with(
            analyze=True, verbose=True, buffers=True, format="text"
        )

    def test_report_renders_text_plan_and_escapes_database_content(self):
        report = render_explain_report(
            [
                {
                    "query_name": "uid_with_features_raw",
                    "raw_sql": "SELECT uid FROM records WHERE uid = %s AND name <> '<tag>'",
                    "statements": [
                        {
                            "sql": "SELECT '<tag>'",
                            "plan": {"Plan": {}},
                            "explain_text": "Index Scan\n  Filter: <tag>",
                            "source": "lookup",
                        }
                    ],
                }
            ],
            100,
        )
        self.assertIn("EXPLAIN ANALYZE VERBOSE (text)", report)
        self.assertIn("Index Scan\n  Filter: &lt;tag&gt;", report)
        self.assertIn("Structured execution plan (JSON)", report)
        self.assertLess(
            report.index("Raw SQL string (sql)"),
            report.index("<h3>Python operation</h3>"),
        )
        self.assertIn("uid = %s", report.lower())
        self.assertIn("&lt;tag&gt;", report)

    def test_explain_measurement_keeps_new_columns_for_every_query(self):
        plan = {"Plan": {"Node Type": "Index Scan"}, "Execution Time": 1.0}
        facts = {
            **observe._aggregate([plan], "lookup"),
            "sql": "SELECT 1",
            "explain_analyze": json.dumps([plan]),
            "explain_text": "Index Scan",
            "statements": [],
        }
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {RESULTS_DIR_ENV: directory}),
            patch.object(run, "explain_lookup", return_value=facts),
            redirect_stdout(io.StringIO()),
        ):
            run._record_explain(
                {
                    **{name: ["uid"] for name, _ in run.LOOKUPS},
                    "recent_by_extra_data_treatment_started_at": [],
                },
                100,
                "prefix",
                {},
            )
            saved = pd.read_parquet(Path(directory) / "explain.parquet").set_index(
                "source_query"
            )
        self.assertTrue(saved.loc["uid_with_features_atomic", "atomic"])
        self.assertEqual(
            saved.loc["uid_with_features_raw", "feature_scope"], "scalar_json"
        )
        self.assertTrue(saved["explain_text"].eq("Index Scan").all())
        self.assertEqual(
            saved.loc["recent_by_extra_data_treatment_started_at", "order_by"],
            "extra_data__treatment_started_at",
        )


if __name__ == "__main__":
    unittest.main()
