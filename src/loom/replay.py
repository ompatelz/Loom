"""Reconstruct a sequential workflow from its recorded activity events."""

import json
from collections.abc import Callable, Generator, Sequence
from contextlib import closing
from copy import deepcopy
from dataclasses import dataclass

type JSONValue = (
    None | bool | int | float | str | list[JSONValue] | dict[str, JSONValue]
)


@dataclass(frozen=True, slots=True)
class Activity:
    step_id: str
    name: str
    arguments: JSONValue


@dataclass(frozen=True, slots=True)
class ActivityScheduled:
    activity: Activity


@dataclass(frozen=True, slots=True)
class ActivityCompleted:
    step_id: str
    result: JSONValue


@dataclass(frozen=True, slots=True)
class Schedule:
    activity: Activity


@dataclass(frozen=True, slots=True)
class Waiting:
    step_id: str


@dataclass(frozen=True, slots=True)
class Completed:
    result: JSONValue


type Workflow = Callable[[JSONValue], Generator[Activity, JSONValue, JSONValue]]
type Event = ActivityScheduled | ActivityCompleted
type Decision = Schedule | Waiting | Completed


class ReplayMismatch(ValueError):
    """Workflow code emitted a different decision from the recorded one."""


class InvalidHistory(ValueError):
    """Recorded events do not describe a valid sequential execution."""


def canonical_json(value: JSONValue) -> str:
    # Python equality treats True and 1 as equal. JSON preserves that distinction.
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def replay(
    workflow: Workflow, run_input: JSONValue, history: Sequence[Event]
) -> Decision:
    """Return the next decision against a read-only activity history.

    Workflow code must be deterministic and free of external effects. An activity
    result is supplied only after its matching schedule and completion are read.
    The caller owns execution and persistence of any newly scheduled work.
    """
    events = iter(history)
    step_ids: set[str] = set()
    result: JSONValue = None

    with closing(workflow(deepcopy(run_input))) as generator:
        while True:
            try:
                activity = generator.send(result)
            except StopIteration as finished:
                if next(events, None) is not None:
                    raise ReplayMismatch(
                        "Workflow returned before its recorded history ended"
                    )
                return Completed(deepcopy(finished.value))

            if not isinstance(activity, Activity):
                raise TypeError("Workflows must yield Activity commands")
            if activity.step_id in step_ids:
                raise ValueError(
                    f"Workflow yielded duplicate step ID {activity.step_id!r}"
                )
            step_ids.add(activity.step_id)
            arguments = canonical_json(activity.arguments)

            scheduled = next(events, None)
            if scheduled is None:
                return Schedule(deepcopy(activity))
            if not isinstance(scheduled, ActivityScheduled):
                raise InvalidHistory(f"Expected a schedule event, found {scheduled!r}")

            recorded = scheduled.activity
            if (
                recorded.step_id,
                recorded.name,
                canonical_json(recorded.arguments),
            ) != (
                activity.step_id,
                activity.name,
                arguments,
            ):
                raise ReplayMismatch(
                    f"Expected {recorded!r}, workflow yielded {activity!r}"
                )

            completion = next(events, None)
            if completion is None:
                return Waiting(activity.step_id)
            if (
                not isinstance(completion, ActivityCompleted)
                or completion.step_id != activity.step_id
            ):
                raise InvalidHistory(
                    f"Expected completion for {activity.step_id!r}, found {completion!r}"
                )
            result = deepcopy(completion.result)
