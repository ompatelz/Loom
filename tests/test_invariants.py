from types import SimpleNamespace

from loom.invariants import check_history


def ev(*items):
    return [
        SimpleNamespace(sequence=i, kind=k, payload=p)
        for i, (k, p) in enumerate(items, 1)
    ]


def rules(*items, **kw):
    return {v.rule for v in check_history(ev(*items), **kw)}


S = ("started", None)
SCHED = ("activity_scheduled", {"step_id": "a", "name": "n", "arguments": 1})
DONE = ("activity_completed", {"step_id": "a", "result": 1})
T = ("timer_scheduled", {"timer_id": "t", "seconds": 5})
FIRED = ("timer_fired", {"timer_id": "t"})
WAIT = ("signal_wait_scheduled", {"wait_id": "w", "name": "go"})
SIG = ("signal_received", {"signal_id": "s1", "name": "go", "payload": 1})
USE = (
    "signal_consumed",
    {"wait_id": "w", "signal_id": "s1", "name": "go", "payload": 1},
)


def retry(n):
    return (
        "activity_retry_scheduled",
        {"step_id": "a", "reason": "x", "retryable": True, "attempts": n},
    )


def test_valid_histories():
    assert not rules(S)
    assert not rules(S, SCHED, DONE, ("completed", 1))
    assert not rules(S, T)  # blocked on a timer
    assert not rules(S, WAIT)  # blocked on a signal wait
    assert not rules(S, T, SIG, FIRED, WAIT, USE, ("completed", 1))
    assert not rules(
        S, SIG, T, FIRED, USE, ("completed", 1)
    )  # early signal, no recorded wait
    assert not rules(S, SCHED, SIG, DONE, WAIT, USE, ("replay_error", {"message": "m"}))
    failed = (
        "failed",
        {"step_id": "a", "reason": "x", "retryable": True, "attempts": 3},
    )
    assert not rules(S, SCHED, retry(1), retry(2), failed)


def test_activity_violations():
    failed = ("failed", {"step_id": "a", "retryable": True, "attempts": 2})
    assert "retryable-failure-exhausted" in rules(S, SCHED, retry(1), failed)
    assert "matches-open-activity" in rules(S, DONE)
    assert "one-open-blocker" in rules(S, SCHED, SCHED)
    assert "complete-without-open-blocker" in rules(S, SCHED, ("completed", 1))
    assert "retry-budget" in rules(S, SCHED, retry(3))


def test_structural_violations():
    assert "contiguous-sequence" in {
        v.rule
        for v in check_history(
            [SimpleNamespace(sequence=2, kind="started", payload=None)]
        )
    }
    assert "nothing-after-terminal" in rules(S, ("completed", 1), SIG)
    assert "nothing-after-terminal" in rules(S, ("replay_error", {"message": "m"}), T)
    assert "known-kind" in rules(S, ("mystery", {}))
    assert not rules(S, ("mystery", {}), allow_unknown=True)


def test_timer_violations():
    assert "timer-reference" in rules(S, FIRED)
    assert "timer-reference" in rules(S, T, FIRED, FIRED)
    assert "unique-timer-id" in rules(S, T, FIRED, T)
    assert "one-open-blocker" in rules(S, T, WAIT)
    assert "complete-without-open-blocker" in rules(S, T, ("completed", 1))
    assert "timer-seconds" in rules(
        S, ("timer_scheduled", {"timer_id": "t", "seconds": -1})
    )


def test_signal_violations():
    assert "unique-signal-id" in rules(S, SIG, SIG)
    assert "signal-shape" in rules(S, ("signal_received", {"name": "go"}))
    assert "signal-reference" in rules(S, WAIT, USE)  # consumed before received
    assert "signal-consumed-once" in rules(
        S, SIG, WAIT, USE, ("signal_consumed", {**USE[1], "wait_id": "w2"})
    )
    assert "consume-matches-wait" in rules(
        S, SIG, WAIT, ("signal_consumed", {**USE[1], "wait_id": "other"})
    )
    assert "consume-matches-signal" in rules(
        S, SIG, WAIT, ("signal_consumed", {**USE[1], "payload": 2})
    )
    assert "unique-wait-id" in rules(S, WAIT, SIG, USE, WAIT)
    second = ("signal_received", {"signal_id": "s2", "name": "go", "payload": 2})
    skipped = (
        "signal_consumed",
        {"wait_id": "w", "signal_id": "s2", "name": "go", "payload": 2},
    )
    assert "signal-order" in rules(S, SIG, second, WAIT, skipped)
