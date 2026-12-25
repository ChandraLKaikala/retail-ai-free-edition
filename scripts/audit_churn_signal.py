"""Measure customer-history signal in isolated synthetic cohorts, without workspace writes."""
import json
from itertools import groupby
import random
import statistics


def evaluate(histories, futures, customers, order_count):
    """Estimate customer-specific inactivity from earlier counts with shrinkage.

    Compare to the exact uniform-assignment baseline at known order volume.
    The volume is fixed by the fixture design and is never estimated from outcomes.
    """
    if type(customers) is not int or customers < 2 or type(order_count) is not int or order_count < 1:
        raise ValueError("Expected a positive fixed future volume and at least two customers")
    if len(histories) != customers or len(futures) != customers:
        raise ValueError("History and outcome cohorts must contain the same declared customers")
    if any(type(count) is not int or count < 0 for count in (*histories, *futures)):
        raise ValueError("Order counts must be nonnegative integers")
    if sum(futures) != order_count:
        raise ValueError("Future cohort volume differs from the fixed fixture design")
    uniform = (1 - 1 / customers) ** order_count
    history_volume = sum(histories)
    scores = [(1 - (count + 1) / (history_volume + customers)) ** order_count
              for count in histories]
    labels = [int(count == 0) for count in futures]
    positives = sum(labels)
    negatives = len(labels) - positives
    if not positives or not negatives:
        raise ValueError("Both outcome classes are required")
    # Mann-Whitney AUC with half credit for tied scores.
    wins = 0
    prior_negatives = 0
    # The score strictly decreases with history count. Use exact ranks so
    # underflow or rounding in the Brier probabilities cannot create ties.
    ranks = sorted((-count, label) for count, label in zip(histories, labels))
    for _, tied in groupby(ranks, key=lambda pair: pair[0]):
        outcomes = [label for _, label in tied]
        pos = sum(outcomes)
        neg = len(outcomes) - pos
        wins += pos * (prior_negatives + neg / 2)
        prior_negatives += neg
    baseline_error = statistics.mean((uniform - label) ** 2 for label in labels)
    error = statistics.mean((score - label) ** 2 for score, label in zip(scores, labels))
    return {"auc": wins / (positives * negatives), "brier_gain": baseline_error - error,
            "observed_inactivity": positives / len(labels), "uniform_inactivity": uniform}


def simulate(seed, heterogeneous, customers=10000, history_orders=16000, future_orders=1600):
    if type(heterogeneous) is not bool:
        raise ValueError("Expected an explicit fixture mode")
    if (type(customers) is not int or customers < 2
            or type(history_orders) is not int or history_orders < 0
            or type(future_orders) is not int or future_orders < 1):
        raise ValueError("Invalid synthetic cohort dimensions")
    rng = random.Random(seed)
    weights = [1 if not heterogeneous or i % 2 else 16 for i in range(customers)]

    def draw(volume):
        counts = [0] * customers
        for customer in rng.choices(range(customers), weights=weights, k=volume):
            counts[customer] += 1
        return counts

    return evaluate(draw(history_orders), draw(future_orders), customers, future_orders)


if __name__ == "__main__":
    print(json.dumps({name: simulate(20261210, variable) for name, variable in
                      [("uniform_assignment", False), ("persistent_propensity_fixture", True)]}, indent=2))
