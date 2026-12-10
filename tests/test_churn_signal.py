from pathlib import Path
import runpy

audit = runpy.run_path(str(Path(__file__).resolve().parents[1] / "scripts/audit_churn_signal.py"))


def test_equal_scores_receive_half_credit():
    result = audit["evaluate"]([2, 2, 2, 2], [0, 2, 0, 2], 4, 4)
    assert result["auc"] == .5
    assert result["brier_gain"] == 0


def test_history_fails_under_uniform_assignment_and_detects_planted_signal():
    for seed in (17, 222, 20261210):
        null = audit["simulate"](seed, False)
        signal = audit["simulate"](seed, True)
        assert abs(null["auc"] - .5) < .03
        assert abs(null["observed_inactivity"] - null["uniform_inactivity"]) < .01
        assert signal["auc"] > .65
        assert signal["brier_gain"] > 0


def test_inconsistent_churn_signal_inputs_are_rejected():
    import pytest
    evaluate = audit["evaluate"]
    for args in (([1, 1], [0, 2, 0], 3, 2),
                 ([1, -1], [0, 2], 2, 2),
                 ([True, 1], [0, 2], 2, 2),
                 ([1, 1], [0, 2], 2, 3),
                 ([1, 1], [0, 2], 2, 0)):
        with pytest.raises(ValueError):
            evaluate(*args)
