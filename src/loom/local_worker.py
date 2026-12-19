"""Trusted-local demo worker: a timer, then an approval signal, then completion."""

import sys
import time
from datetime import timedelta

from loom.replay import InvalidWorkflowInput, JSONValue, Timer, WaitSignal
from loom.store import Store
from loom.worker import work_once

DEMO_TYPE = "approval_demo"


def approval_timer(run_input: JSONValue) -> Timer:
    delay = run_input.get("delay_seconds", 2) if isinstance(run_input, dict) else 2
    try:
        return Timer("delay", delay)
    except ValueError as error:
        raise InvalidWorkflowInput(
            "delay_seconds must be a finite non-negative number of at most 100 years"
        ) from error


def approval_demo(run_input: JSONValue):
    """Wait `delay_seconds` (default 2), then for an `approval` signal; return it."""
    yield approval_timer(run_input)
    approval = yield WaitSignal("approval", "approval")
    return {"approved": approval}


def run_worker(
    store: Store, queue: str, *, max_seconds: float, poll: float = 0.2
) -> int:
    """Process tasks until `max_seconds` pass. Return how many tasks ran."""
    deadline = time.monotonic() + max_seconds
    done = 0
    while time.monotonic() < deadline:
        try:
            worked = work_once(
                store,
                queue,
                {DEMO_TYPE: approval_demo},
                {},
                lease_for=timedelta(seconds=30),
            )
        except Exception as error:  # a bad task is leased away, not a crashed worker
            print(f"worker error: {error!r}", file=sys.stderr)
            worked = False
        done += worked
        if not worked:
            time.sleep(poll)
    return done
