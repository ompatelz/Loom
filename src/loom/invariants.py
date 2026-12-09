"""Check recorded workflow histories (and their rows) against engine invariants.

A run is sequential: at most one *blocker* is open at a time (an activity, a
timer or a signal wait). External inputs (`signal_received`, `timer_fired`) may
arrive at any time before the terminal event. A run blocked on a timer or a
signal wait legitimately has no open task.
"""

from collections.abc import Iterable
from dataclasses import dataclass

import psycopg

from loom.store import MAX_ACTIVITY_ATTEMPTS, RecordedEvent

TERMINAL = {"completed", "failed", "replay_error"}
# Events written by the store outside any task (their own transaction).
EXTERNAL = {"started", "signal_received", "timer_fired"}
KNOWN = {
    "started",
    "activity_scheduled",
    "activity_completed",
    "activity_retry_scheduled",
    "failed",
    "completed",
    "timer_scheduled",
    "timer_fired",
    "signal_received",
    "signal_wait_scheduled",
    "signal_consumed",
    "replay_error",
}


@dataclass(frozen=True, slots=True)
class Violation:
    sequence: int | None
    rule: str
    detail: str


@dataclass(slots=True)
class Scan:
    violations: list[Violation]
    blocker: tuple[str, str] | None  # ("activity" | "timer" | "wait", id) while open
    terminal: str | None


def scan_history(
    events: Iterable,
    *,
    max_attempts: int = MAX_ACTIVITY_ATTEMPTS,
    allow_unknown: bool = False,
) -> Scan:
    bad: list[Violation] = []

    def fail(seq, rule, detail):
        bad.append(Violation(seq, rule, detail))

    steps: set[str] = set()
    timers: dict[str, str] = {}  # timer_id -> scheduled | fired
    waits: set[str] = set()
    received: dict[str, tuple] = {}  # signal_id -> (name, payload)
    pending: list[str] = []  # received, not yet consumed, in arrival order
    blocker: tuple[str, str] | None = None
    retries = 0
    terminal: str | None = None
    expected = 1

    def block(seq, kind, ident):
        nonlocal blocker
        if blocker is not None:
            fail(seq, "one-open-blocker", f"{blocker} is open, found {kind} {ident!r}")
        blocker = (kind, ident)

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

        p = payload if isinstance(payload, dict) else {}
        step = p.get("step_id")
        match kind:
            case "activity_scheduled":
                if step in steps:
                    fail(seq, "unique-step-id", f"{step!r} scheduled twice")
                steps.add(step)
                block(seq, "activity", step)
                retries = 0
            case "activity_completed" | "activity_retry_scheduled" | "failed":
                if blocker != ("activity", step):
                    fail(
                        seq,
                        "matches-open-activity",
                        f"{kind} for {step!r}, open is {blocker}",
                    )
                attempts = p.get("attempts")
                if kind == "activity_completed":
                    blocker = None
                elif kind == "activity_retry_scheduled":
                    if not p.get("retryable"):
                        fail(
                            seq,
                            "retry-is-retryable",
                            "retry recorded for non-retryable failure",
                        )
                    if not retries + 1 <= attempts < max_attempts:
                        fail(
                            seq,
                            "retry-budget",
                            f"attempts={attempts} after {retries} retries",
                        )
                    retries += 1
                else:
                    if not retries + 1 <= attempts <= max_attempts:
                        fail(
                            seq,
                            "failure-attempts",
                            f"attempts={attempts} after {retries} retries",
                        )
                    if p.get("retryable") and attempts != max_attempts:
                        fail(
                            seq,
                            "retryable-failure-exhausted",
                            f"gave up at attempt {attempts}",
                        )
                    blocker, terminal = None, kind
            case "timer_scheduled":
                tid = p.get("timer_id")
                if not isinstance(tid, str):
                    fail(seq, "timer-id", "timer_scheduled has no timer_id")
                if tid in timers:
                    fail(seq, "unique-timer-id", f"{tid!r} scheduled twice")
                if not isinstance(p.get("seconds"), int | float) or p["seconds"] < 0:
                    fail(seq, "timer-seconds", f"bad seconds {p.get('seconds')!r}")
                timers[tid] = "scheduled"
                block(seq, "timer", tid)
            case "timer_fired":
                tid = p.get("timer_id")
                if timers.get(tid) != "scheduled":
                    fail(
                        seq,
                        "timer-reference",
                        f"fired {tid!r} in state {timers.get(tid)!r}",
                    )
                else:
                    timers[tid] = "fired"
                if blocker == ("timer", tid):
                    blocker = None
            case "signal_received":
                sid = p.get("signal_id")
                if (
                    not isinstance(sid, str)
                    or not isinstance(p.get("name"), str)
                    or "payload" not in p
                ):
                    fail(seq, "signal-shape", f"bad signal_received {payload!r}")
                elif sid in received:
                    fail(seq, "unique-signal-id", f"{sid!r} received twice")
                else:
                    received[sid] = (p["name"], p["payload"])
                    pending.append(sid)
            case "signal_wait_scheduled":
                wid = p.get("wait_id")
                if wid in waits:
                    fail(seq, "unique-wait-id", f"{wid!r} scheduled twice")
                waits.add(wid)
                block(seq, "wait", wid)
            case "signal_consumed":
                wid, sid = p.get("wait_id"), p.get("signal_id")
                if blocker is not None and blocker[0] != "wait":
                    fail(
                        seq, "one-open-blocker", f"{blocker} is open at signal_consumed"
                    )
                elif blocker is not None and blocker[1] != wid:
                    fail(
                        seq,
                        "consume-matches-wait",
                        f"consumed {wid!r}, open wait is {blocker[1]!r}",
                    )
                elif blocker is None:
                    # Early signal: consumed with no recorded wait, which must be new.
                    if wid in waits:
                        fail(seq, "unique-wait-id", f"{wid!r} already resolved")
                    waits.add(wid)
                if sid not in received:
                    fail(
                        seq,
                        "signal-reference",
                        f"{sid!r} was never received before consumption",
                    )
                elif sid not in pending:
                    fail(seq, "signal-consumed-once", f"{sid!r} consumed twice")
                else:
                    name, body = received[sid]
                    if (p.get("name"), p.get("payload")) != (name, body):
                        fail(
                            seq,
                            "consume-matches-signal",
                            f"{sid!r} recorded as {(name, body)!r}",
                        )
                    first = next(s for s in pending if received[s][0] == name)
                    if first != sid:
                        fail(seq, "signal-order", f"{first!r} arrived before {sid!r}")
                    pending.remove(sid)
                blocker = None
            case "completed":
                if blocker is not None:
                    fail(
                        seq, "complete-without-open-blocker", f"{blocker} is still open"
                    )
                terminal = kind
            case "replay_error":
                if not isinstance(p.get("message"), str):
                    fail(seq, "replay-error-shape", "replay_error has no message")
                terminal = kind
    return Scan(bad, blocker, terminal)


def check_history(events: Iterable, **kw) -> list[Violation]:
    """Check objects with .sequence, .kind and .payload; return all violations found."""
    return scan_history(events, **kw).violations


def check_run(conn: psycopg.Connection, run_id) -> list[Violation]:
    """scan_history plus cross-checks between events, the run row, tasks, timers and signals."""
    events = [
        RecordedEvent(*r)
        for r in conn.execute(
            "SELECT sequence, kind, payload FROM workflow_events WHERE run_id = %s ORDER BY sequence",
            (run_id,),
        )
    ]
    scan = scan_history(events)
    bad = scan.violations

    def fail(rule, detail):
        bad.append(Violation(None, rule, detail))

    if not events:
        return [*bad, Violation(None, "run-has-events", "no events")]
    done = scan.terminal is not None
    version, completed = conn.execute(
        "SELECT version, completed FROM workflow_runs WHERE id = %s", (run_id,)
    ).fetchone()
    if version != events[-1].sequence:
        fail("version-matches-history", f"{version} != {events[-1].sequence}")
    if completed != done:
        fail("completed-flag", f"flag={completed}, terminal event={scan.terminal}")

    tasks = conn.execute(
        "SELECT id, completion_sequence, attempt FROM workflow_tasks WHERE run_id = %s",
        (run_id,),
    ).fetchall()
    open_tasks = sum(t[1] is None for t in tasks)
    # A run blocked on a timer or signal wait may be idle (0 tasks) or be woken (1).
    idle_ok = scan.blocker is not None and scan.blocker[0] in {"timer", "wait"}
    allowed = {0} if done else {0, 1} if idle_ok else {1}
    if open_tasks not in allowed:
        fail(
            "open-task-count",
            f"{open_tasks} open; blocker={scan.blocker}, terminal={scan.terminal}",
        )
    if sorted(t[1] for t in tasks if t[1] is not None) != [
        e.sequence for e in events if e.kind not in EXTERNAL
    ]:
        fail("event-per-task", "task completions do not match task-written events")
    for task_id, _, attempt in tasks:
        if attempt > MAX_ACTIVITY_ATTEMPTS + 1:
            fail("attempt-bound", f"task {task_id} attempt {attempt}")

    by_seq = {e.sequence: e for e in events}
    timers = conn.execute(
        "SELECT timer_id, scheduled_sequence, fired_sequence FROM workflow_timers WHERE run_id = %s",
        (run_id,),
    ).fetchall()
    for tid, sched, fired in timers:
        if (
            (e := by_seq.get(sched)) is None
            or e.kind != "timer_scheduled"
            or e.payload["timer_id"] != tid
        ):
            fail("timer-row-scheduled", f"{tid!r} -> sequence {sched}")
        if fired is not None and (
            (e := by_seq.get(fired)) is None
            or e.kind != "timer_fired"
            or e.payload["timer_id"] != tid
        ):
            fail("timer-row-fired", f"{tid!r} -> sequence {fired}")
    scheduled = sorted(
        e.payload["timer_id"] for e in events if e.kind == "timer_scheduled"
    )
    fired_ids = sorted(e.payload["timer_id"] for e in events if e.kind == "timer_fired")
    if scheduled != sorted(t[0] for t in timers):
        fail("timer-rows", "timer rows differ from timer_scheduled events")
    if fired_ids != sorted(t[0] for t in timers if t[2] is not None):
        fail("timer-rows", "fired timer rows differ from timer_fired events")

    receipts = conn.execute(
        "SELECT signal_id, name, sequence, consumed_sequence FROM workflow_signals WHERE run_id = %s",
        (run_id,),
    ).fetchall()
    for sid, name, seq, consumed in receipts:
        if (
            (e := by_seq.get(seq)) is None
            or e.kind != "signal_received"
            or e.payload["signal_id"] != sid
        ):
            fail("signal-row-received", f"{sid!r} -> sequence {seq}")
        if consumed is not None and (
            (e := by_seq.get(consumed)) is None
            or e.kind != "signal_consumed"
            or e.payload["signal_id"] != sid
        ):
            fail("signal-row-consumed", f"{sid!r} -> sequence {consumed}")
    if sorted(
        e.payload["signal_id"] for e in events if e.kind == "signal_received"
    ) != sorted(r[0] for r in receipts):
        fail("signal-rows", "signal rows differ from signal_received events")
    if sorted(
        e.payload["signal_id"] for e in events if e.kind == "signal_consumed"
    ) != sorted(r[0] for r in receipts if r[3] is not None):
        fail("signal-rows", "consumed signal rows differ from signal_consumed events")
    return bad
