from copy import deepcopy
from dataclasses import replace

import pytest

from loom.demo import review
from loom.replay import (
    Activity,
    ActivityCompleted,
    ActivityScheduled,
    Completed,
    InvalidHistory,
    ReplayMismatch,
    Schedule,
    Waiting,
    replay,
)

RUN_INPUT = {"document": "review-me.txt", "priority": 1}
ARTIFACT = {"artifact_id": "example-1"}
RECEIPT = {"reviewed": True}
GENERATE = Activity("generate", "generate_artifact", RUN_INPUT)
REVIEW = Activity("review", "record_review", ARTIFACT)
HISTORY = (
    ActivityScheduled(GENERATE),
    ActivityCompleted("generate", ARTIFACT),
    ActivityScheduled(REVIEW),
    ActivityCompleted("review", RECEIPT),
)


@pytest.mark.parametrize(
    ("event_count", "expected"),
    [
        (0, Schedule(GENERATE)),
        (1, Waiting("generate")),
        (2, Schedule(REVIEW)),
        (3, Waiting("review")),
        (4, Completed(RECEIPT)),
    ],
)
def test_replay_decision_at_each_history_prefix(event_count, expected):
    snapshot = HISTORY[:event_count]
    assert replay(review, RUN_INPUT, snapshot) == expected
    assert replay(review, RUN_INPUT, snapshot) == expected


def test_canonical_arguments_ignore_object_key_order():
    reordered = {"priority": 1, "document": "review-me.txt"}
    assert replay(review, reordered, HISTORY) == Completed(RECEIPT)


@pytest.mark.parametrize(
    "changed",
    [
        replace(GENERATE, step_id="different-id"),
        replace(GENERATE, name="different-activity"),
        replace(GENERATE, arguments={**RUN_INPUT, "priority": True}),
    ],
)
def test_replay_rejects_a_changed_recorded_command(changed):
    def changed_review(_):
        yield changed

    with pytest.raises(ReplayMismatch, match="Expected .*workflow yielded"):
        replay(changed_review, RUN_INPUT, HISTORY)


def test_replay_rejects_a_workflow_that_now_finishes_before_recorded_steps():
    def shortened_review(run_input):
        return (yield Activity("generate", "generate_artifact", run_input))

    with pytest.raises(ReplayMismatch, match="before its recorded history ended"):
        replay(shortened_review, RUN_INPUT, HISTORY)


@pytest.mark.parametrize(
    "history",
    [
        (ActivityCompleted("generate", ARTIFACT),),
        (HISTORY[0], ActivityCompleted("review", ARTIFACT)),
        (HISTORY[0], HISTORY[0]),
    ],
)
def test_replay_rejects_incompatible_event_order(history):
    with pytest.raises(InvalidHistory):
        replay(review, RUN_INPUT, history)


def test_completed_null_result_is_distinct_from_an_activity_still_waiting():
    history = (HISTORY[0], ActivityCompleted("generate", None))
    assert replay(review, RUN_INPUT, history) == Schedule(
        Activity("review", "record_review", None)
    )


def test_one_workflow_cannot_reuse_an_activity_id():
    def duplicate_step(run_input):
        yield Activity("generate", "generate_artifact", run_input)
        yield Activity("generate", "record_review", None)

    with pytest.raises(ValueError, match="duplicate step ID"):
        replay(duplicate_step, RUN_INPUT, HISTORY[:2])


def test_workflow_mutation_cannot_change_the_replay_input_or_recorded_result():
    def mutating_workflow(run_input):
        run_input["local_only"] = True
        artifact = yield GENERATE
        artifact["reviewed"] = True
        return artifact

    run_input = deepcopy(RUN_INPUT)
    history = deepcopy(HISTORY[:2])
    expected = Completed({**ARTIFACT, "reviewed": True})
    assert replay(mutating_workflow, run_input, history) == expected
    assert replay(mutating_workflow, run_input, history) == expected
    assert run_input == RUN_INPUT
    assert history == HISTORY[:2]
