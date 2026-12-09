from types import SimpleNamespace

from loom.invariants import check_history


def ev(*items):
    return [SimpleNamespace(sequence=i, kind=k, payload=p) for i, (k, p) in enumerate(items, 1)]


def rules(events, **kw):
    return {v.rule for v in check_history(events, **kw)}


S = ("started", {})
SCHED = ("activity_scheduled", {"step_id": "a", "name": "n", "arguments": 1})
DONE = ("activity_completed", {"step_id": "a", "result": 1})


def test_valid_histories():
    assert not check_history(ev(S))
    assert not check_history(ev(S, SCHED, DONE, ("completed", 1)))


def test_retry_then_failure_is_valid():
    r = lambda n: ("activity_retry_scheduled", {"step_id": "a", "reason": "x", "retryable": True, "attempts": n})  # noqa: E731
    failed = ("failed", {"step_id": "a", "reason": "x", "retryable": True, "attempts": 3})
    assert not check_history(ev(S, SCHED, r(1), r(2), failed))
    assert "retryable-failure-exhausted" in rules(ev(S, SCHED, r(1), ("failed", {"step_id": "a", "retryable": True, "attempts": 2})))


def test_structural_violations():
    assert "contiguous-sequence" in rules([SimpleNamespace(sequence=2, kind="started", payload={})])
    assert "nothing-after-terminal" in rules(ev(S, SCHED, DONE, ("completed", 1), SCHED))
    assert "complete-without-open-activity" in rules(ev(S, SCHED, ("completed", 1)))
    assert "matches-open-activity" in rules(ev(S, DONE))
    assert "one-open-activity" in rules(ev(S, SCHED, SCHED))
    assert "known-kind" in rules(ev(S, ("mystery", {})))
    assert not rules(ev(S, ("mystery", {})), allow_unknown=True)


def test_timer_and_signal_events():
    t = lambda k, i="t1": (k, {"timer_id": i})  # noqa: E731
    assert not check_history(ev(S, t("timer_started"), ("signal_received", {"name": "go"}), t("timer_fired"), ("completed", 1)))
    assert "timer-open" in rules(ev(S, t("timer_started"), t("timer_fired"), t("timer_cancelled")))
    assert "timer-open" in rules(ev(S, t("timer_fired")))
    assert "unique-timer-id" in rules(ev(S, t("timer_started"), t("timer_started")))
    assert "signal-name" in rules(ev(S, ("signal_received", {})))
