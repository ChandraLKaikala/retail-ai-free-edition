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


def test_extreme_volume_preserves_order_even_when_both_probabilities_underflow():
    assert audit["evaluate"]([1, 2], [0, 5000], 2, 5000)["auc"] == 1
    assert audit["evaluate"]([2, 1], [0, 5000], 2, 5000)["auc"] == 0
    assert audit["evaluate"]([2, 2], [0, 5000], 2, 5000)["auc"] == .5


def test_simulator_rejects_mislabeled_or_negative_volume_fixtures():
    import pytest
    for mode, history in (("False", 50), (False, -1), (True, True)):
        with pytest.raises(ValueError):
            audit["simulate"](11, mode, customers=10, history_orders=history, future_orders=2)
