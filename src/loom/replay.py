"""Reconstruct a sequential workflow from its recorded activity events."""

import json
from collections.abc import Callable, Generator, Sequence
from contextlib import closing
from copy import deepcopy
from dataclasses import dataclass

type JSONValue = (
    None | bool | int | float | str | list[JSONValue] | dict[str, JSONValue]
)


# PostgreSQL rejects `make_interval` for far larger values, which would make the
# timer's decision task fail on every attempt.
MAX_TIMER_SECONDS = 100 * 365 * 24 * 3600


@dataclass(frozen=True, slots=True)
class Activity:
    step_id: str
    name: str
    arguments: JSONValue


@dataclass(frozen=True, slots=True)
class Timer:
    """Wait for `seconds` of database time. The workflow resumes with None."""

    timer_id: str
    seconds: float

    def __post_init__(self) -> None:
        if (
            isinstance(self.seconds, bool)
            or not isinstance(self.seconds, int | float)
            or not 0 <= self.seconds <= MAX_TIMER_SECONDS
        ):
            raise ValueError(
                "Timer seconds must be a finite non-negative number of at most 100 years"
            )


@dataclass(frozen=True, slots=True)
class WaitSignal:
    """Wait for the next unconsumed signal called `name`. Resumes with its payload."""

    wait_id: str
    name: str


@dataclass(frozen=True, slots=True)
class ActivityScheduled:
    activity: Activity


@dataclass(frozen=True, slots=True)
class ActivityCompleted:
    step_id: str
    result: JSONValue


@dataclass(frozen=True, slots=True)
class TimerScheduled:
    timer: Timer


@dataclass(frozen=True, slots=True)
class TimerFired:
    timer_id: str


@dataclass(frozen=True, slots=True)
class SignalReceived:
    signal_id: str
    name: str
    payload: JSONValue


@dataclass(frozen=True, slots=True)
class SignalWaitScheduled:
    wait: WaitSignal


@dataclass(frozen=True, slots=True)
class SignalConsumed:
    wait_id: str
    signal_id: str
    name: str
    payload: JSONValue


@dataclass(frozen=True, slots=True)
class Schedule:
    activity: Activity


@dataclass(frozen=True, slots=True)
class StartTimer:
    timer: Timer


@dataclass(frozen=True, slots=True)
class AwaitSignal:
    wait: WaitSignal


@dataclass(frozen=True, slots=True)
class ConsumeSignal:
    wait: WaitSignal
    signal_id: str
    payload: JSONValue


@dataclass(frozen=True, slots=True)
class Waiting:
    step_id: str


@dataclass(frozen=True, slots=True)
class Completed:
    result: JSONValue


type Command = Activity | Timer | WaitSignal
type Workflow = Callable[[JSONValue], Generator[Command, JSONValue, JSONValue]]
type Event = (
    ActivityScheduled
    | ActivityCompleted
    | TimerScheduled
    | TimerFired
    | SignalReceived
    | SignalWaitScheduled
    | SignalConsumed
)
type Decision = (
    Schedule | StartTimer | AwaitSignal | ConsumeSignal | Waiting | Completed
)

_SCHEDULES = (ActivityScheduled, TimerScheduled, SignalWaitScheduled)


class ReplayMismatch(ValueError):
    """Workflow code emitted a different decision from the recorded one."""


class InvalidHistory(ValueError):
    """Recorded events do not describe a valid sequential execution."""


class InvalidWorkflowInput(ValueError):
    """Workflow input cannot produce a valid decision."""


def canonical_json(value: JSONValue) -> str:
    # Python equality treats True and 1 as equal. JSON preserves that distinction.
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def replay(
    workflow: Workflow, run_input: JSONValue, history: Sequence[Event]
) -> Decision:
    """Return the next decision against a read-only history.

    Workflow code must be deterministic and free of external effects. Results are
    supplied only from recorded events. Signals may be recorded at any point; each
    is consumed once, in arrival order, by the first matching wait that follows.
    The caller owns execution and persistence of any newly scheduled work.
    """
    events = iter(history)
    ids: set[str] = set()
    inbox: list[SignalReceived] = []
    consumed: set[str] = set()
    result: JSONValue = None

    def next_event() -> Event | None:
        for event in events:
            if not isinstance(event, SignalReceived):
                return event
            inbox.append(event)
        return None

    def expect[E](
        event: Event | None, kind: type[E], command: Command, *, scheduling: bool = True
    ) -> E:
        if isinstance(event, kind):
            return event
        error = (
            ReplayMismatch
            if scheduling and isinstance(event, _SCHEDULES)
            else InvalidHistory
        )
        raise error(f"Expected {kind.__name__} for {command!r}, found {event!r}")

    def first_signal(name: str) -> SignalReceived | None:
        return next(
            (s for s in inbox if s.name == name and s.signal_id not in consumed), None
        )

    with closing(workflow(deepcopy(run_input))) as generator:
        while True:
            try:
                command = generator.send(result)
            except StopIteration as finished:
                if next_event() is not None:
                    raise ReplayMismatch(
                        "Workflow returned before its recorded history ended"
                    )
                return Completed(deepcopy(finished.value))

            if not isinstance(command, Activity | Timer | WaitSignal):
                raise TypeError("Workflows must yield Activity, Timer or WaitSignal")
            command_id = _command_id(command)
            if command_id in ids:
                raise ValueError(f"Workflow yielded duplicate step ID {command_id!r}")
            ids.add(command_id)

            event = next_event()
            match command:
                case Activity():
                    if event is None:
                        return Schedule(deepcopy(command))
                    recorded = expect(event, ActivityScheduled, command).activity
                    if _key(recorded) != _key(command):
                        raise ReplayMismatch(
                            f"Expected {recorded!r}, workflow yielded {command!r}"
                        )
                    completion = next_event()
                    if completion is None:
                        return Waiting(command.step_id)
                    done = expect(
                        completion, ActivityCompleted, command, scheduling=False
                    )
                    if done.step_id != command.step_id:
                        raise InvalidHistory(
                            f"Expected completion for {command.step_id!r}, found {completion!r}"
                        )
                    result = deepcopy(done.result)
                case Timer():
                    if event is None:
                        return StartTimer(command)
                    recorded = expect(event, TimerScheduled, command).timer
                    if recorded != command:
                        raise ReplayMismatch(
                            f"Expected {recorded!r}, workflow yielded {command!r}"
                        )
                    fired = next_event()
                    if fired is None:
                        return Waiting(command.timer_id)
                    if (
                        expect(fired, TimerFired, command, scheduling=False).timer_id
                        != command.timer_id
                    ):
                        raise InvalidHistory(
                            f"Expected firing of {command.timer_id!r}, found {fired!r}"
                        )
                    result = None
                case WaitSignal():
                    scheduled = isinstance(event, SignalWaitScheduled)
                    if scheduled:
                        if event.wait != command:
                            raise ReplayMismatch(
                                f"Expected {event.wait!r}, workflow yielded {command!r}"
                            )
                        event = next_event()
                    if event is None:
                        # Early signals resolve without recording a wait first.
                        signal = first_signal(command.name)
                        if signal is not None:
                            return ConsumeSignal(
                                command, signal.signal_id, deepcopy(signal.payload)
                            )
                        return (
                            Waiting(command.wait_id)
                            if scheduled
                            else AwaitSignal(command)
                        )
                    taken = expect(event, SignalConsumed, command, scheduling=False)
                    signal = first_signal(command.name)
                    if (
                        taken.wait_id != command.wait_id
                        or signal is None
                        or (taken.signal_id, taken.name)
                        != (signal.signal_id, command.name)
                        or canonical_json(taken.payload)
                        != canonical_json(signal.payload)
                    ):
                        raise InvalidHistory(
                            f"Recorded {taken!r} is not the next signal for {command!r}"
                        )
                    consumed.add(taken.signal_id)
                    result = deepcopy(taken.payload)


def _command_id(command: Command) -> str:
    match command:
        case Activity():
            return command.step_id
        case Timer():
            return command.timer_id
        case WaitSignal():
            return command.wait_id


def _key(activity: Activity) -> tuple[str, str, str]:
    return activity.step_id, activity.name, canonical_json(activity.arguments)
