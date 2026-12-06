"""Run the two-activity review example using the PostgreSQL event store."""

import argparse
import json
import os
from dataclasses import asdict
from datetime import timedelta
from uuid import uuid4

from loom.demo import review
from loom.store import Store
from loom.worker import work_once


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
    activities = {
        "generate_artifact": lambda _lease, _activity: {"artifact_id": "example-1"},
        "record_review": lambda _lease, _activity: {"reviewed": True},
    }

    while work_once(
        store, queue, {"review": review}, activities, lease_for=timedelta(minutes=1)
    ):
        pass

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
