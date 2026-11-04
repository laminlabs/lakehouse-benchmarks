"""Failure budgets and successful timing isolation without a database."""

import io
import unittest
from contextlib import redirect_stdout
from unittest.mock import Mock, patch

from experiments.record_scalability import query_timing as timing


class QueryTimingTests(unittest.TestCase):
    def measure(self, outcomes, repetitions=3, **kwargs):
        profile = Mock(side_effect=outcomes)
        with (
            patch.object(timing.time, "sleep") as sleep,
            redirect_stdout(io.StringIO()),
        ):
            result = timing.time_query(
                "query",
                lambda: None,
                repetitions,
                profile=profile,
                checkpoint=kwargs.pop("checkpoint", Mock()),
                recover=kwargs.pop("recover", Mock()),
                **kwargs,
            )
        return result, profile, sleep

    def test_successes_do_not_reset_failure_budget_and_partial_results_survive(self):
        ok = (42, {"sql_execute_count": 1, "sql_execute_ms": 0.0})
        error = RuntimeError("temporary failure")
        snapshots = []
        result, profile, sleep = self.measure(
            [error, error, ok, error, ok, error, error, ok],
            checkpoint=lambda rows, errors, status: snapshots.append(
                (len(rows), len(errors), dict(status))
            ),
        )
        samples, errors, status = result
        self.assertEqual(profile.call_count, 7)
        self.assertEqual([row["repetition"] for row in samples], [1, 2])
        self.assertEqual([row["attempt"] for row in samples], [3, 2])
        self.assertEqual([row["query_attempt"] for row in samples], [3, 5])
        self.assertEqual(len(errors), 5)
        self.assertEqual(status["status"], "skipped")
        self.assertEqual(snapshots[-1][:2], (2, 5))
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [1, 2, 4, 8])

    def test_timings_exclude_failure_recovery_wait_and_checkpoint_time(self):
        clock = [0.0]
        calls = [0]
        cause = Exception("server deadlock")
        cause.sqlstate = "40P01"

        def advance(seconds):
            clock[0] += seconds

        def profile(fn):
            calls[0] += 1
            advance(0.1 if calls[0] == 1 else 0.2)
            if calls[0] == 1:
                raise RuntimeError("failed") from cause
            return 5, {"sql_execute_count": 1, "sql_execute_ms": 100.0}

        with (
            patch.object(timing.time, "perf_counter", side_effect=lambda: clock[0]),
            patch.object(timing.time, "sleep", side_effect=advance),
            redirect_stdout(io.StringIO()),
        ):
            samples, errors, status = timing.time_query(
                "query",
                lambda: None,
                1,
                profile=profile,
                recover=lambda: advance(10),
                checkpoint=lambda *args: advance(20),
            )
        self.assertEqual(samples[0]["latency_ms"], 200)
        self.assertEqual(errors[0]["failed_latency_ms"], 100)
        self.assertEqual(errors[0]["retry_wait_ms"], 1000)
        self.assertEqual(errors[0]["sqlstate"], "40P01")
        self.assertEqual(errors[0]["cause_message"], "server deadlock")
        self.assertEqual(status["status"], "completed")

    def test_exhaustion_and_next_query_get_independent_budgets(self):
        for _ in range(2):
            (samples, errors, status), profile, sleep = self.measure(
                [ValueError("bad SQL")] * 5
            )
            self.assertEqual(profile.call_count, 5)
            self.assertEqual(samples, [])
            self.assertEqual(len(errors), 5)
            self.assertTrue(errors[-1]["skipped"])
            self.assertEqual(errors[-1]["retry_wait_ms"], 0)
            self.assertEqual(status["completed_repetitions"], 0)
            self.assertEqual(sleep.call_count, 4)

    def test_recovery_failure_is_saved_and_does_not_abort_skip(self):
        (_samples, errors, status), _, _ = self.measure(
            [RuntimeError("offline")] * 5,
            recover=Mock(side_effect=ValueError("still offline")),
        )
        self.assertEqual(status["status"], "skipped")
        self.assertTrue(
            all(row["recovery_error"] == "ValueError: still offline" for row in errors)
        )

    def test_interrupts_and_checkpoint_failures_are_not_retried(self):
        with self.assertRaises(KeyboardInterrupt):
            self.measure([KeyboardInterrupt()])
        with self.assertRaisesRegex(OSError, "disk full"):
            self.measure([(1, {})], checkpoint=Mock(side_effect=OSError("disk full")))


if __name__ == "__main__":
    unittest.main()
