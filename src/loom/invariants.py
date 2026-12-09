"""Check recorded workflow histories (and their task rows) against engine invariants."""

from collections.abc import Iterable
from dataclasses import dataclass

import psycopg

from loom.store import MAX_ACTIVITY_ATTEMPTS

TERMINAL = {"completed", "failed"}
# Event kinds this checker understands. Timer and signal kinds are checked by
# shape only; add a branch in check_history when their engine semantics land.
KNOWN = {
    "started",
    "activity_scheduled",
    "activity_completed",
    "activity_retry_scheduled",
    "failed",
    "completed",
    "timer_started",
    "timer_fired",
    "timer_cancelled",
    "signal_received",
}


@dataclass(frozen=True, slots=True)
class Violation:
    sequence: int | None
    rule: str
    detail: str


def check_history(
    events: Iterable,
    *,
    max_attempts: int = MAX_ACTIVITY_ATTEMPTS,
    allow_unknown: bool = False,
) -> list[Violation]:
    """Check objects with .sequence, .kind and .payload; return all violations found."""
    bad: list[Violation] = []

    def fail(seq, rule, detail):
        bad.append(Violation(seq, rule, detail))

    steps: set[str] = set()
    timers: dict[str, str] = {}  # timer_id -> open | fired | cancelled
    open_step: str | None = None
    retries = 0
    terminal: str | None = None
    expected = 1

    for event in events:
        seq, kind, payload = event.sequence, event.kind, event.payload
        if seq != expected:
            fail(seq, "contiguous-sequence", f"expected {expected}, found {seq}")
        expected = seq + 1
        if seq == 1 and kind != "started":
            fail(seq, "starts-with-started", f"first event is {kind!r}")
        if seq != 1 and kind == "started":
            fail(seq, "single-start", "started appears after the first event")
        if terminal:
            fail(seq, "nothing-after-terminal", f"{kind!r} follows {terminal!r}")
        if kind not in KNOWN:
            if not allow_unknown:
                fail(seq, "known-kind", f"unknown event kind {kind!r}")
            continue

        step = payload.get("step_id") if isinstance(payload, dict) else None
        match kind:
            case "activity_scheduled":
                if open_step is not None:
                    fail(seq, "one-open-activity", f"{open_step!r} is still open")
                if step in steps:
                    fail(seq, "unique-step-id", f"{step!r} scheduled twice")
                steps.add(step)
                open_step, retries = step, 0
            case "activity_completed" | "activity_retry_scheduled" | "failed":
                if step != open_step:
                    fail(seq, "matches-open-activity", f"{kind} for {step!r}, open is {open_step!r}")
                attempts = payload.get("attempts") if kind != "activity_completed" else None
                if kind == "activity_retry_scheduled":
                    if not payload.get("retryable"):
                        fail(seq, "retry-is-retryable", "retry recorded for non-retryable failure")
                    if not retries + 1 <= attempts < max_attempts:
                        fail(seq, "retry-budget", f"attempts={attempts} after {retries} retries")
                    retries += 1
                else:
                    if kind == "failed" and not (retries + 1 <= attempts <= max_attempts):
                        fail(seq, "failure-attempts", f"attempts={attempts} after {retries} retries")
                    if kind == "failed" and payload.get("retryable") and attempts != max_attempts:
                        fail(seq, "retryable-failure-exhausted", f"gave up at attempt {attempts}")
                    open_step = None
                if kind == "failed":
                    terminal = kind
            case "completed":
                if open_step is not None:
                    fail(seq, "complete-without-open-activity", f"{open_step!r} is still open")
                terminal = kind
            case "timer_started" | "timer_fired" | "timer_cancelled":
                tid = payload.get("timer_id") if isinstance(payload, dict) else None
                if tid is None:
                    fail(seq, "timer-id", f"{kind} has no timer_id")
                elif kind == "timer_started":
                    if tid in timers:
                        fail(seq, "unique-timer-id", f"{tid!r} started twice")
                    timers[tid] = "open"
                elif timers.get(tid) != "open":
                    fail(seq, "timer-open", f"{kind} for {tid!r} in state {timers.get(tid)!r}")
                else:
                    timers[tid] = kind.removeprefix("timer_")
            case "signal_received":
                if not isinstance(payload, dict) or "name" not in payload:
                    fail(seq, "signal-name", "signal_received has no name")
    return bad


def check_run(conn: psycopg.Connection, run_id) -> list[Violation]:
    """check_history plus cross-checks between events, the run row and task rows."""
    from loom.store import RecordedEvent

    events = [
        RecordedEvent(*r)
        for r in conn.execute(
            "SELECT sequence, kind, payload FROM workflow_events WHERE run_id = %s ORDER BY sequence",
            (run_id,),
        )
    ]
    bad = check_history(events)
    if not events:
        return bad + [Violation(None, "run-has-events", "no events")]
    last = events[-1]
    done = last.kind in TERMINAL
    version, completed = conn.execute(
        "SELECT version, completed FROM workflow_runs WHERE id = %s", (run_id,)
    ).fetchone()
    if version != last.sequence:
        bad.append(Violation(None, "version-matches-history", f"{version} != {last.sequence}"))
    if completed != done:
        bad.append(Violation(None, "completed-flag", f"flag={completed}, terminal event={done}"))
    tasks = conn.execute(
        "SELECT id, source_sequence, completion_sequence, attempt FROM workflow_tasks WHERE run_id = %s",
        (run_id,),
    ).fetchall()
    open_tasks = [t for t in tasks if t[2] is None]
    if len(open_tasks) != (0 if done else 1):
        bad.append(Violation(None, "open-task-count", f"{len(open_tasks)} open, terminal={done}"))
    completions = sorted(t[2] for t in tasks if t[2] is not None)
    # Every event after `started` is the output of exactly one task.
    if completions != [e.sequence for e in events[1:]]:
        bad.append(Violation(None, "event-per-task", f"task completions {completions}"))
    for task_id, _, _, attempt in tasks:
        if attempt > MAX_ACTIVITY_ATTEMPTS + 1:
            bad.append(Violation(None, "attempt-bound", f"task {task_id} attempt {attempt}"))
    return bad
