import os

import pytest

from loom.simulation import make_plan, predict, run_scenario

DSN = os.environ.get("LOOM_TEST_DSN")


def test_plan_is_reproducible_and_model_has_both_outcomes():
    assert make_plan(3, 20) == make_plan(3, 20)
    assert {predict(p) for p in make_plan(3, 20)} == {"completed", "failed"}


@pytest.mark.skipif(not DSN, reason="Set LOOM_TEST_DSN to run against PostgreSQL")
@pytest.mark.parametrize("mode", ["simulated", "process"])
def test_scenario_matches_model_and_invariants(mode):
    result = run_scenario(DSN, seed=1, mode=mode, workflows=4)
    assert result["invariant_violations"] == []
    assert result["model_mismatches"] == []
    assert result["duplicate_effects"] == 0
