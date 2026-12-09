"""Execute one claimed workflow decision or activity at a time."""

from collections.abc import Callable, Mapping
from datetime import timedelta

from loom.replay import (
    Activity,
    ActivityCompleted,
    ActivityScheduled,
    Event,
    InvalidHistory,
    InvalidWorkflowInput,
    JSONValue,
    ReplayMismatch,
    SignalConsumed,
    SignalReceived,
    SignalWaitScheduled,
    Timer,
    TimerFired,
    TimerScheduled,
    Waiting,
    WaitSignal,
    Workflow,
    replay,
)
from loom.store import (
    MAX_ACTIVITY_ATTEMPTS,
    ActivityFailed,
    Lease,
    RecordedEvent,
    ReplayFailed,
    Store,
)

type ActivityHandler = Callable[[Lease, Activity], JSONValue]


class ActivityError(Exception):
    """A handled activity failure that can be reported to the store."""

    def __init__(self, message: str, *, retryable: bool = True) -> None:
        super().__init__(message)
        self.retryable = retryable


def activity_history(records: list[RecordedEvent]) -> list[Event]:
    events: list[Event] = []
    for record in records:
        if record.kind == "activity_scheduled":
            events.append(ActivityScheduled(Activity(**record.payload)))
        elif record.kind == "activity_completed":
            events.append(ActivityCompleted(**record.payload))
        elif record.kind == "timer_scheduled":
            events.append(TimerScheduled(Timer(**record.payload)))
        elif record.kind == "timer_fired":
            events.append(TimerFired(**record.payload))
        elif record.kind == "signal_received":
            events.append(SignalReceived(**record.payload))
        elif record.kind == "signal_wait_scheduled":
            events.append(SignalWaitScheduled(WaitSignal(**record.payload)))
        elif record.kind == "signal_consumed":
            events.append(SignalConsumed(**record.payload))
    return events


def work_once(
    store: Store,
    queue: str,
    workflows: Mapping[str, Workflow],
    activities: Mapping[str, ActivityHandler],
    *,
    lease_for: timedelta,
) -> bool:
    """Claim and process one task. Activities execute outside the storage transaction."""
    fired = store.fire_due_timers(queue)
    lease = store.claim(queue, lease_for)
    if lease is None:
        return fired > 0

    records = store.history(lease.run_id)
    if lease.kind == "decision":
        try:
            result = replay(
                workflows[lease.workflow_type],
                records[0].payload,
                activity_history(records),
            )
        except (ReplayMismatch, InvalidHistory, InvalidWorkflowInput) as error:
            result = ReplayFailed(str(error))
        if isinstance(result, Waiting):
            raise RuntimeError("A decision task cannot follow an incomplete activity")
    else:
        activity = Activity(**records[lease.source_sequence - 1].payload)
        result = _run_activity(lease, activity, activities)
    store.complete(lease, records[-1].sequence, result)
    return True


def _run_activity(
    lease: Lease, activity: Activity, activities: Mapping[str, ActivityHandler]
) -> ActivityCompleted | ActivityFailed:
    if lease.attempt > MAX_ACTIVITY_ATTEMPTS:
        return ActivityFailed(
            activity.step_id, "Activity leases exhausted", retryable=False
        )
    if activity.name not in activities:
        return ActivityFailed(
            activity.step_id, "Activity is not registered", retryable=False
        )
    try:
        output = activities[activity.name](lease, activity)
    except ActivityError as error:
        return ActivityFailed(activity.step_id, str(error), retryable=error.retryable)
    return ActivityCompleted(activity.step_id, output)
