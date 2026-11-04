"""Combined/legacy timing inputs and explicit partial-query coverage."""

import io
import unittest
from contextlib import redirect_stdout
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pandas as pd

from experiments.record_scalability.analyses import query_latency as analysis


def artifact(name, frame):
    return SimpleNamespace(
        uid=name, key=f"observations/{name}.parquet", load=lambda: frame.copy()
    )


def samples(name, count):
    return pd.DataFrame(
        [
            {
                "query_name": name,
                "measurement_kind": "lookup",
                "repetition": i + 1,
                "latency_ms": float(i + 1),
                "n_rows": 4000,
                "value": 500,
                "sql_execute_count": 1,
                "sql_execute_ms": 0.5,
            }
            for i in range(count)
        ],
        columns=[
            "query_name",
            "measurement_kind",
            "repetition",
            "latency_ms",
            "n_rows",
            "value",
            "sql_execute_count",
            "sql_execute_ms",
        ],
    )


def status(name, completed, failures=0):
    return {
        "query_name": name,
        "status": "completed" if completed == 3 else "skipped",
        "completed_repetitions": completed,
        "requested_repetitions": 3,
        "failure_count": failures,
        "total_attempts": completed + failures,
        "n_rows": 4000,
    }


class AnalysisInputTests(unittest.TestCase):
    def load(self, inputs):
        source = SimpleNamespace(
            uid="source", run=SimpleNamespace(uid="run", params={"n_repetitions": 3})
        )
        observation = MagicMock(uid="observation")
        with (
            patch.object(analysis, "artifacts", return_value=inputs),
            redirect_stdout(io.StringIO()),
        ):
            return analysis.load_samples(
                MagicMock(), source, [(4000, observation, {"n_repetitions": 3})]
            )

    def test_combined_table_retains_partial_samples_and_reports_zero_success_skips(
        self,
    ):
        table = pd.concat(
            [samples("healthy", 3), samples("partial", 1)], ignore_index=True
        )
        result = self.load(
            [
                artifact("query_timings", table),
                artifact(
                    "query_status",
                    pd.DataFrame(
                        [
                            status("healthy", 3),
                            status("partial", 1, 5),
                            status("skipped", 0, 5),
                        ]
                    ),
                ),
                artifact(
                    "query_errors",
                    pd.DataFrame(
                        [{"query_name": "skipped", "failed_latency_ms": 99999}]
                    ),
                ),
            ]
        )
        self.assertEqual(len(result), 4)
        self.assertEqual(set(result.query_name), {"healthy", "partial"})
        summary = analysis.summarize(result).set_index("query_name")
        self.assertEqual(summary.loc["partial", "query_status"], "skipped")
        self.assertEqual(summary.loc["partial", "count"], 1)
        self.assertEqual(summary.loc["partial", "failure_count"], 5)
        self.assertEqual(summary.loc["partial", "requested_repetitions"], 3)

    def test_historical_per_query_tables_still_load(self):
        result = self.load(
            [
                artifact("first", samples("first", 3)),
                artifact("second", samples("second", 3)),
            ]
        )
        self.assertEqual(len(result), 6)
        self.assertTrue(result.query_status.eq("completed").all())

    def test_incomplete_data_without_status_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "Incomplete repetitions"):
            self.load([artifact("old_query", samples("old_query", 1))])
        with self.assertRaisesRegex(ValueError, "require one status"):
            self.load([artifact("query_timings", samples("query", 3))])

    def test_missing_timings_and_unfinished_status_are_rejected(self):
        for rows in (
            [status("missing", 3)],
            [{**status("running", 0), "status": "running"}],
        ):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                self.load(
                    [
                        artifact("query_timings", samples("unused", 0)),
                        artifact("query_status", pd.DataFrame(rows)),
                    ]
                )

    def test_all_skipped_observation_is_explicit_not_zero_latency(self):
        with self.assertRaisesRegex(ValueError, "no successful query measurements"):
            self.load(
                [
                    artifact("query_timings", samples("query", 0)),
                    artifact("query_status", pd.DataFrame([status("query", 0, 5)])),
                ]
            )


if __name__ == "__main__":
    unittest.main()
