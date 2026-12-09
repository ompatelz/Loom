"""PostgreSQL storage for sequential workflow runs and fenced task leases."""

import json
from collections.abc import Callable
from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import timedelta
from importlib.resources import files
from uuid import UUID, uuid4

import psycopg
from psycopg.types.json import Json

from loom.replay import (
    ActivityCompleted,
    AwaitSignal,
    Completed,
    ConsumeSignal,
    JSONValue,
    Schedule,
    StartTimer,
    canonical_json,
)

MAX_ACTIVITY_ATTEMPTS = 3
type TaskResult = (
    Schedule
    | StartTimer
    | AwaitSignal
    | ConsumeSignal
    | ActivityCompleted
    | ActivityFailed
    | Completed
    | ReplayFailed
)


@dataclass(frozen=True, slots=True)
class ActivityFailed:
    step_id: str
    reason: str
    retryable: bool = True


@dataclass(frozen=True, slots=True)
class ReplayFailed:
    """Terminal: workflow code no longer matches its recorded history."""

    message: str


class Conflict(ValueError):
    """A request conflicts with previously recorded state."""


class StaleLease(Conflict):
    """The worker no longer owns the requested task attempt."""


@dataclass(frozen=True, slots=True)
class Lease:
    task_id: int
    run_id: UUID
    kind: str
    source_sequence: int
    attempt: int
    token: UUID
    workflow_type: str


@dataclass(frozen=True, slots=True)
class RecordedEvent:
    sequence: int
    kind: str
    payload: JSONValue


class Store:
    """A store with one short transaction per operation.

    A supplied connection context must commit on success and roll back on error.
    Its caller owns the lifetime of any underlying pool.
    """

    def __init__(
        self,
        dsn: str,
        *,
        connection: Callable[[], AbstractContextManager[psycopg.Connection]]
        | None = None,
    ) -> None:
        self.dsn = dsn
        self._connection = connection if connection is not None else self._connect

    def _connect(self) -> psycopg.Connection:
        return psycopg.connect(self.dsn)

    def migrate(self) -> None:
        migrations = ("001_persistence.sql", "002_recovery.sql", "003_waits.sql")
        with self._connection() as conn:
            conn.execute("SELECT pg_advisory_xact_lock(637320001)")
            conn.execute(
                "CREATE TABLE IF NOT EXISTS loom_migrations (version integer PRIMARY KEY)"
            )
            applied = {
                row[0] for row in conn.execute("SELECT version FROM loom_migrations")
            }
            for version, migration in enumerate(migrations, start=1):
                if version not in applied:
                    conn.execute(
                        files("loom")
                        .joinpath("migrations", migration)
                        .read_text("utf-8")
                    )
                    conn.execute(
                        "INSERT INTO loom_migrations (version) VALUES (%s)", (version,)
                    )

    def start(
        self, workflow_id: str, workflow_type: str, queue: str, input: JSONValue
    ) -> UUID:
        """Create a run and its first decision atomically, or return the existing ID."""
        encoded = canonical_json(input)
        with self._connection() as conn:
            created = conn.execute(
                """
                INSERT INTO workflow_runs (id, workflow_id, workflow_type, queue, input)
                VALUES (%s, %s, %s, %s, %s::json)
                ON CONFLICT (workflow_id) DO NOTHING RETURNING id
                """,
                (uuid4(), workflow_id, workflow_type, queue, encoded),
            ).fetchone()
            if created is None:
                existing = conn.execute(
                    "SELECT id, workflow_type, queue, input FROM workflow_runs WHERE workflow_id = %s",
                    (workflow_id,),
                ).fetchone()
                run_id, saved_type, saved_queue, saved_input = existing
                if (saved_type, saved_queue, canonical_json(saved_input)) != (
                    workflow_type,
                    queue,
                    encoded,
                ):
                    raise Conflict(
                        f"Workflow ID {workflow_id!r} already has different start parameters"
                    )
                return run_id

            (run_id,) = created
            conn.execute(
                "INSERT INTO workflow_events (run_id, sequence, kind, payload) VALUES (%s, 1, 'started', %s)",
                (run_id, Json(input, dumps=canonical_json)),
            )
            conn.execute(
                """
                INSERT INTO workflow_tasks (run_id, source_sequence, queue, kind)
                VALUES (%s, 1, %s, 'decision')
                """,
                (run_id, queue),
            )
            return run_id

    def history(self, run_id: UUID) -> list[RecordedEvent]:
        with self._connection() as conn:
            rows = conn.execute(
                "SELECT sequence, kind, payload FROM workflow_events WHERE run_id = %s ORDER BY sequence",
                (run_id,),
            ).fetchall()
        return [RecordedEvent(*row) for row in rows]

    def claim(self, queue: str, lease_for: timedelta) -> Lease | None:
        if lease_for <= timedelta(0):
            raise ValueError("Lease duration must be positive")
        with self._connection() as conn:
            row = conn.execute(
                """
                UPDATE workflow_tasks
                SET lease_token = %s, lease_expires_at = statement_timestamp() + %s,
                    claimable_at = statement_timestamp() + %s +
                        CASE WHEN kind = 'activity' AND attempt + 1 < %s
                             THEN LEAST(attempt + 1, 4) * interval '1 second'
                             ELSE interval '0 seconds' END,
                    attempt = attempt + 1
                WHERE id = (
                    SELECT id FROM workflow_tasks
                    WHERE queue = %s AND completion_sequence IS NULL
                      AND claimable_at <= statement_timestamp()
                    ORDER BY claimable_at, id
                    LIMIT 1 FOR UPDATE SKIP LOCKED
                )
                RETURNING id, run_id, kind, source_sequence, attempt, lease_token,
                    (SELECT workflow_type FROM workflow_runs WHERE id = workflow_tasks.run_id)
                """,
                (uuid4(), lease_for, lease_for, MAX_ACTIVITY_ATTEMPTS, queue),
            ).fetchone()
        return Lease(*row) if row else None

    def complete(self, lease: Lease, expected_version: int, result: TaskResult) -> int:
        """Commit the next event and any follow-up task. Return its history sequence."""
        match result:
            case Schedule(activity):
                kind = "activity_scheduled"
                payload = {
                    "step_id": activity.step_id,
                    "name": activity.name,
                    "arguments": activity.arguments,
                }
                task_kind, next_task = "decision", "activity"
            case StartTimer(timer):
                kind = "timer_scheduled"
                payload = {"timer_id": timer.timer_id, "seconds": timer.seconds}
                task_kind, next_task = "decision", None
            case AwaitSignal(wait):
                kind = "signal_wait_scheduled"
                payload = {"wait_id": wait.wait_id, "name": wait.name}
                task_kind, next_task = "decision", None
            case ConsumeSignal(wait, signal_id, signal_payload):
                kind = "signal_consumed"
                payload = {
                    "wait_id": wait.wait_id,
                    "signal_id": signal_id,
                    "name": wait.name,
                    "payload": signal_payload,
                }
                task_kind, next_task = "decision", "decision"
            case ReplayFailed(message):
                kind = "replay_error"
                payload = {"message": message}
                task_kind, next_task = "decision", None
            case ActivityCompleted(step_id, output):
                kind = "activity_completed"
                payload = {"step_id": step_id, "result": output}
                task_kind, next_task = "activity", "decision"
            case ActivityFailed(step_id, reason, retryable):
                kind = "failed"
                payload = {"step_id": step_id, "reason": reason, "retryable": retryable}
                task_kind, next_task = "activity", None
            case Completed(output):
                kind = "completed"
                payload = output
                task_kind, next_task = "decision", None
            case _:
                raise TypeError(
                    "Expected a scheduling, activity result, or terminal decision"
                )

        # An activity result is valid at any later version, so its receipt omits the version.
        request = canonical_json(
            {
                "version": expected_version if task_kind == "decision" else None,
                "kind": kind,
                "payload": payload,
            }
        )
        with self._connection() as conn:
            run = conn.execute(
                "SELECT version, completed, queue FROM workflow_runs WHERE id = %s FOR UPDATE",
                (lease.run_id,),
            ).fetchone()
            task = conn.execute(
                """
                SELECT t.lease_token, t.kind, t.lease_expires_at, t.completion_sequence,
                       t.completion_request, e.payload, t.attempt, t.source_sequence
                FROM workflow_tasks t JOIN workflow_events e
                  ON (e.run_id, e.sequence) = (t.run_id, t.source_sequence)
                WHERE t.id = %s AND t.run_id = %s
                FOR UPDATE OF t
                """,
                (lease.task_id, lease.run_id),
            ).fetchone()
            if task is None or task[0] is None or task[0] != lease.token:
                raise StaleLease(f"Task {lease.task_id} is owned by another attempt")

            (
                _,
                saved_kind,
                expires,
                prior_sequence,
                prior_request,
                source,
                attempt,
                source_sequence,
            ) = task
            if prior_sequence is not None:
                if saved_kind == "activity":
                    # Receipts from migrations 001/002 embed the version; ignore it.
                    prior_request = canonical_json(
                        {**json.loads(prior_request), "version": None}
                    )
                if request != prior_request:
                    raise Conflict(
                        f"Task {lease.task_id} already accepted a different completion"
                    )
                return prior_sequence

            (now,) = conn.execute("SELECT clock_timestamp()").fetchone()
            if expires <= now:
                raise StaleLease(f"Task {lease.task_id} lease expired")
            version, completed, queue = run
            if saved_kind != task_kind:
                raise Conflict(
                    f"Cannot complete a {saved_kind} task with a {task_kind} result"
                )
            if completed:
                raise Conflict(f"Run is closed at version {version}")
            if saved_kind == "decision" and version != expected_version:
                # Input arrived mid-decision. Void the lease with the requeue so this
                # token cannot commit against the new version before a replacement claims.
                conn.execute(
                    """
                    UPDATE workflow_tasks SET lease_token = NULL, lease_expires_at = NULL,
                        claimable_at = clock_timestamp() WHERE id = %s
                    """,
                    (lease.task_id,),
                )
                conn.commit()
                raise Conflict(
                    f"Expected open run at version {expected_version}, found version {version}"
                )
            if saved_kind == "activity":
                # While an activity is open only signals can be appended, and they
                # do not invalidate its result. Anything else means the run moved on.
                other = conn.execute(
                    """
                    SELECT 1 FROM workflow_events WHERE run_id = %s
                      AND sequence > %s AND kind <> 'signal_received' LIMIT 1
                    """,
                    (lease.run_id, expected_version),
                ).fetchone()
                if not source_sequence <= expected_version <= version or other:
                    raise Conflict(
                        f"Activity result at version {expected_version} conflicts with history at {version}"
                    )
            if (
                isinstance(result, (ActivityCompleted, ActivityFailed))
                and result.step_id != source["step_id"]
            ):
                raise Conflict("Activity result does not match the scheduled step")

            if (
                isinstance(result, ActivityCompleted)
                and attempt > MAX_ACTIVITY_ATTEMPTS
            ):
                raise Conflict("Activity attempt budget exhausted")

            retry = (
                isinstance(result, ActivityFailed)
                and result.retryable
                and attempt < MAX_ACTIVITY_ATTEMPTS
            )
            if retry:
                kind, next_task = "activity_retry_scheduled", "activity"
            if isinstance(result, ActivityFailed):
                payload = {**payload, "attempts": min(attempt, MAX_ACTIVITY_ATTEMPTS)}

            sequence = version + 1
            conn.execute(
                "INSERT INTO workflow_events (run_id, sequence, kind, payload) VALUES (%s, %s, %s, %s)",
                (lease.run_id, sequence, kind, Json(payload, dumps=canonical_json)),
            )
            conn.execute(
                "UPDATE workflow_tasks SET completion_sequence = %s, completion_request = %s WHERE id = %s",
                (sequence, request, lease.task_id),
            )
            waits = isinstance(result, (StartTimer, AwaitSignal))
            conn.execute(
                "UPDATE workflow_runs SET version = %s, completed = %s WHERE id = %s",
                (sequence, next_task is None and not waits, lease.run_id),
            )
            if isinstance(result, StartTimer):
                conn.execute(
                    """
                    INSERT INTO workflow_timers (run_id, timer_id, due_at, scheduled_sequence)
                    VALUES (%s, %s, clock_timestamp() + make_interval(secs => %s), %s)
                    """,
                    (
                        lease.run_id,
                        result.timer.timer_id,
                        result.timer.seconds,
                        sequence,
                    ),
                )
            if (
                isinstance(result, ConsumeSignal)
                and not conn.execute(
                    """
                UPDATE workflow_signals SET consumed_sequence = %s
                WHERE run_id = %s AND signal_id = %s AND name = %s
                  AND request = %s AND consumed_sequence IS NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM workflow_signals earlier
                      WHERE earlier.run_id = workflow_signals.run_id
                        AND earlier.name = workflow_signals.name
                        AND earlier.consumed_sequence IS NULL
                        AND earlier.sequence < workflow_signals.sequence)
                RETURNING 1
                """,
                    (
                        sequence,
                        lease.run_id,
                        result.signal_id,
                        result.wait.name,
                        canonical_json(
                            {"name": result.wait.name, "payload": result.payload}
                        ),
                    ),
                ).fetchone()
            ):
                raise Conflict(
                    f"Signal {result.signal_id!r} is unknown, consumed, out of order, or has a different payload"
                )
            if next_task is not None:
                conn.execute(
                    """
                    INSERT INTO workflow_tasks (run_id, source_sequence, queue, kind, attempt, claimable_at)
                    VALUES (%s, %s, %s, %s, %s, clock_timestamp() + %s)
                    """,
                    (
                        lease.run_id,
                        source_sequence if retry else sequence,
                        queue,
                        next_task,
                        attempt if retry else 0,
                        timedelta(seconds=min(attempt, 4) if retry else 0),
                    ),
                )
            return sequence

    def signal(
        self, run_id: UUID, signal_id: str, name: str, payload: JSONValue
    ) -> int:
        """Persist a signal on an open run. Return its history sequence.

        Repeating a client signal ID with the same request returns the original sequence.
        """
        request = canonical_json({"name": name, "payload": payload})
        with self._connection() as conn:
            run = conn.execute(
                "SELECT version, completed, queue FROM workflow_runs WHERE id = %s FOR UPDATE",
                (run_id,),
            ).fetchone()
            if run is None:
                raise LookupError(f"Unknown run {run_id}")
            prior = conn.execute(
                "SELECT request, sequence FROM workflow_signals WHERE run_id = %s AND signal_id = %s",
                (run_id, signal_id),
            ).fetchone()
            if prior is not None:
                if prior[0] != request:
                    raise Conflict(
                        f"Signal ID {signal_id!r} was used for a different signal"
                    )
                return prior[1]
            version, completed, queue = run
            if completed:
                raise Conflict("Run is closed and cannot accept new signals")

            sequence = version + 1
            conn.execute(
                "INSERT INTO workflow_events (run_id, sequence, kind, payload) VALUES (%s, %s, 'signal_received', %s)",
                (
                    run_id,
                    sequence,
                    Json(
                        {"signal_id": signal_id, "name": name, "payload": payload},
                        dumps=canonical_json,
                    ),
                ),
            )
            conn.execute(
                "INSERT INTO workflow_signals (run_id, signal_id, name, request, sequence) VALUES (%s, %s, %s, %s, %s)",
                (run_id, signal_id, name, request, sequence),
            )
            conn.execute(
                "UPDATE workflow_runs SET version = %s WHERE id = %s",
                (sequence, run_id),
            )
            # An open task will see this signal in fresh history; an idle matching wait needs a wakeup.
            last = conn.execute(
                """
                SELECT kind, payload FROM workflow_events
                WHERE run_id = %s AND kind <> 'signal_received'
                ORDER BY sequence DESC LIMIT 1
                """,
                (run_id,),
            ).fetchone()
            if last[0] == "signal_wait_scheduled" and last[1]["name"] == name:
                _wake(conn, run_id, sequence, queue)
            return sequence

    def fire_due_timers(self, queue: str) -> int:
        """Fire each overdue timer once, by database time. Return how many fired."""
        fired = 0
        while True:
            with self._connection() as conn:
                due = conn.execute(
                    """
                    SELECT t.run_id, t.timer_id FROM workflow_timers t
                    JOIN workflow_runs r ON r.id = t.run_id
                    WHERE r.queue = %s AND NOT r.completed AND t.fired_sequence IS NULL
                      AND t.due_at <= clock_timestamp()
                    ORDER BY t.due_at, t.run_id LIMIT 1
                    """,
                    (queue,),
                ).fetchone()
                if due is None:
                    return fired
                run_id, timer_id = due
                # Run lock first, then the timer row; a racing firer re-checks under the lock.
                version, completed = conn.execute(
                    "SELECT version, completed FROM workflow_runs WHERE id = %s FOR UPDATE",
                    (run_id,),
                ).fetchone()
                pending = conn.execute(
                    """
                    SELECT 1 FROM workflow_timers WHERE run_id = %s AND timer_id = %s
                      AND fired_sequence IS NULL AND due_at <= clock_timestamp()
                    FOR UPDATE
                    """,
                    (run_id, timer_id),
                ).fetchone()
                if completed or pending is None:
                    continue
                sequence = version + 1
                conn.execute(
                    "INSERT INTO workflow_events (run_id, sequence, kind, payload) VALUES (%s, %s, 'timer_fired', %s)",
                    (
                        run_id,
                        sequence,
                        Json({"timer_id": timer_id}, dumps=canonical_json),
                    ),
                )
                conn.execute(
                    "UPDATE workflow_timers SET fired_sequence = %s WHERE run_id = %s AND timer_id = %s",
                    (sequence, run_id, timer_id),
                )
                conn.execute(
                    "UPDATE workflow_runs SET version = %s WHERE id = %s",
                    (sequence, run_id),
                )
                _wake(conn, run_id, sequence, queue)
                fired += 1


def _wake(conn: psycopg.Connection, run_id: UUID, sequence: int, queue: str) -> None:
    conn.execute(
        """
        INSERT INTO workflow_tasks (run_id, source_sequence, queue, kind)
        SELECT %s, %s, %s, 'decision'
        WHERE NOT EXISTS (
            SELECT 1 FROM workflow_tasks WHERE run_id = %s AND completion_sequence IS NULL
        )
        """,
        (run_id, sequence, queue, run_id),
    )
