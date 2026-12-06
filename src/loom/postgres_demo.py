"""Run the two-activity review example using the PostgreSQL event store."""

import argparse
import json
import os
from dataclasses import asdict
from datetime import timedelta
from uuid import uuid4

from loom.demo import review
from loom.replay import (
    Activity,
    ActivityCompleted,
    ActivityScheduled,
    Event,
    JSONValue,
    replay,
)
from loom.store import RecordedEvent, Store


def _activity_history(records: list[RecordedEvent]) -> list[Event]:
    events: list[Event] = []
    for record in records:
        if record.kind == "activity_scheduled":
            events.append(ActivityScheduled(Activity(**record.payload)))
        elif record.kind == "activity_completed":
            events.append(ActivityCompleted(**record.payload))
    return events


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.parse_args()
    dsn = os.environ.get("LOOM_DSN")
    if not dsn:
        parser.error("Set LOOM_DSN to a PostgreSQL database for the demo")

    store = Store(dsn)
    store.migrate()
    queue = f"review-demo-{uuid4()}"
    run_id = store.start(queue, "review", queue, {"document": "review-me.txt"})
    outputs: dict[str, JSONValue] = {
        "generate_artifact": {"artifact_id": "example-1"},
        "record_review": {"reviewed": True},
    }

    while lease := store.claim(queue, timedelta(minutes=1)):
        records = store.history(run_id)
        if lease.kind == "decision":
            result = replay(review, records[0].payload, _activity_history(records))
        else:
            activity = Activity(**records[lease.source_sequence - 1].payload)
            result = ActivityCompleted(activity.step_id, outputs[activity.name])
        store.complete(lease, records[-1].sequence, result)

    history = store.history(run_id)
    if history[-1].kind != "completed":
        raise RuntimeError("Review demo stopped before completing its workflow")
    print(
        json.dumps(
            {"run_id": str(run_id), "history": [asdict(event) for event in history]},
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
