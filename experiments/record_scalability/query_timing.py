"""Time successful query attempts and retain failures separately."""

from __future__ import annotations

import time

MAX_FAILURES = 5
TIMING_COLUMNS = (
    "query_name",
    "repetition",
    "attempt",
    "query_attempt",
    "latency_ms",
    "value",
    "sql_execute_count",
    "sql_execute_ms",
)
ERROR_COLUMNS = (
    "query_name",
    "repetition",
    "attempt",
    "query_attempt",
    "failure_count",
    "failed_latency_ms",
    "retry_wait_ms",
    "skipped",
    "error_type",
    "error_message",
    "sqlstate",
    "cause_type",
    "cause_message",
    "recovery_error",
)
STATUS_COLUMNS = (
    "query_name",
    "status",
    "requested_repetitions",
    "completed_repetitions",
    "failure_count",
    "total_attempts",
)


def error_details(error: Exception) -> dict:
    cause = error.__cause__
    return {
        "error_type": type(error).__name__,
        "error_message": str(error),
        "sqlstate": (
            getattr(cause, "sqlstate", None)
            or getattr(cause, "pgcode", None)
            or getattr(error, "sqlstate", None)
            or getattr(error, "pgcode", None)
            or ""
        ),
        "cause_type": type(cause).__name__ if cause is not None else "",
        "cause_message": str(cause) if cause is not None else "",
    }


def time_query(name, replay, repetitions, *, profile, checkpoint, recover):
    """Allow five failures per query/milestone, without resetting on success.

    Retry the failed repetition. On exhaustion, retain prior successes and skip
    the remaining repetitions. Checkpoint and recovery time are outside timers.
    KeyboardInterrupt/SystemExit and checkpoint errors intentionally propagate.
    """
    if repetitions < 1:
        raise ValueError("repetitions must be >= 1")
    samples, errors = [], []
    status = {
        "query_name": name,
        "status": "running",
        "requested_repetitions": repetitions,
        "completed_repetitions": 0,
        "failure_count": 0,
        "total_attempts": 0,
    }
    for repetition in range(1, repetitions + 1):
        attempt = 0
        while True:
            attempt += 1
            status["total_attempts"] += 1
            identity = {
                "query_name": name,
                "repetition": repetition,
                "attempt": attempt,
                "query_attempt": status["total_attempts"],
            }
            started = time.perf_counter()
            try:
                value, stats = profile(replay)
            except Exception as error:  # noqa: BLE001 — record any timed-query failure
                elapsed = (time.perf_counter() - started) * 1000
                status["failure_count"] += 1
                skipped = status["failure_count"] == MAX_FAILURES
                delay = 0 if skipped else 2 ** (status["failure_count"] - 1)
                failure = {
                    **identity,
                    **error_details(error),
                    "failure_count": status["failure_count"],
                    "failed_latency_ms": round(elapsed, 3),
                    "retry_wait_ms": delay * 1000,
                    "skipped": skipped,
                    "recovery_error": "",
                }
                errors.append(failure)
                status["status"] = "skipped" if skipped else "running"
                print(
                    f"[warn] query {name} repetition {repetition}: "
                    f"failure {len(errors)}/{MAX_FAILURES}: "
                    f"{failure['error_type']}: {error} "
                    f"(SQLSTATE {failure['sqlstate'] or 'unavailable'}); "
                    + ("skipping query" if skipped else f"retrying in {delay}s"),
                    flush=True,
                )
                # Atomic lookups have already rolled back on leaving replay().
                # Reconnect unusable connections, including before the next type.
                try:
                    recover()
                except Exception as recovery_error:  # noqa: BLE001 — preserve recovery diagnostics
                    failure["recovery_error"] = (
                        f"{type(recovery_error).__name__}: {recovery_error}"
                    )
                checkpoint(samples, errors, status)
                if skipped:
                    return samples, errors, status
                time.sleep(delay)
            else:
                elapsed = (time.perf_counter() - started) * 1000
                samples.append(
                    {
                        **identity,
                        "latency_ms": round(elapsed, 3),
                        "value": value,
                        **stats,
                    }
                )
                status["completed_repetitions"] += 1
                if repetition == repetitions:
                    status["status"] = "completed"
                checkpoint(samples, errors, status)
                break
    return samples, errors, status
