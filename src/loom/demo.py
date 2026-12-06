"""Run an in-memory review workflow with recorded activity results."""

from collections.abc import Generator

from loom.replay import (
    Activity,
    ActivityCompleted,
    ActivityScheduled,
    Event,
    JSONValue,
    replay,
)


def review(run_input: JSONValue) -> Generator[Activity, JSONValue, JSONValue]:
    artifact = yield Activity("generate", "generate_artifact", run_input)
    receipt = yield Activity("review", "record_review", artifact)
    return receipt


def main() -> None:
    run_input = {"document": "review-me.txt"}
    artifact = {"artifact_id": "example-1"}
    receipt = {"reviewed": True}
    events: list[Event] = [
        ActivityScheduled(Activity("generate", "generate_artifact", run_input)),
        ActivityCompleted("generate", artifact),
        ActivityScheduled(Activity("review", "record_review", artifact)),
        ActivityCompleted("review", receipt),
    ]
    for event_count in range(len(events) + 1):
        print(
            f"{event_count} recorded events -> {replay(review, run_input, events[:event_count])}"
        )


if __name__ == "__main__":
    main()
