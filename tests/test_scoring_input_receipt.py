import re
import sqlite3
from pathlib import Path

import pytest


SOURCE = (Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse/04_ml_training.py").read_text(encoding="utf-8")
RECEIPT = dict(model_run_id="run", model_version="15", segmentation_version="14",
               feature_cutoff="2026-12-10", scoring_publication_id="pub",
               scoring_orders_version=78, scoring_customers_version=76)
PARAMS = dict(modelrun="run",churn_version="15",segment_version="14",cutoff="2026-12-10",
              publication="pub",orders_version=78,customers_version=76)


@pytest.mark.parametrize("field", list(RECEIPT))
def test_null_and_mismatched_publication_receipts_block_the_staged_generation(field):
    checks = SOURCE.split("OR NOT (model_run_id <=> :modelrun)", 1)[1].split(") bad", 1)[0]
    checks = "NOT (model_run_id <=> :modelrun)" + checks
    checks = checks.replace("<=>", "IS")
    with sqlite3.connect(":memory:") as conn:
        columns = ", ".join(f":row_{name} AS {name}" for name in RECEIPT)
        for change, expected in [(RECEIPT[field],0), (None,1), ("different",1)]:
            row = {**RECEIPT,field:change}
            args = {**PARAMS,**{"row_"+k:v for k,v in row.items()}}
            assert conn.execute(f"SELECT {checks} FROM (SELECT {columns})",args).fetchone() == (expected,)


def test_nullable_additions_and_projection_use_the_pinned_scoring_inputs():
    for name, expression in [("scoring_publication_id","publication_id"),
                             ("scoring_orders_version",'source_versions["fact_orders"]'),
                             ("scoring_customers_version",'source_versions["dim_customers"]')]:
        assert f'.withColumn("{name}", F.lit({expression})' in SOURCE
        assert re.search(fr'"{name}":"(?:BIGINT|STRING)"',SOURCE)


@pytest.mark.parametrize(
    "change, expected",
    [
        ({}, 0),
        ({"anomaly_score_raw": 100.0}, 0),
        ({"anomaly_score_raw": float("inf")}, 1),
        ({"anomaly_score_raw": float("-inf")}, 1),
        ({"anomaly_score_raw": None}, 1),
        ({"churn_predicted": 2}, 1),
        ({"churn_predicted": None}, 1),
        ({"churn_probability": .49, "churn_predicted": 1}, 1),
        ({"churn_probability": .5, "churn_predicted": 1}, 0),
        ({"anomaly_score_raw": -0.1, "is_anomaly": 0}, 0),
        ({"anomaly_score_raw": 0, "is_anomaly": 0}, 0),
        ({"anomaly_score_raw": 0.1, "is_anomaly": 0}, 1),
        ({"is_anomaly": None}, 1),
        ({"is_anomaly": 2}, 1),
        ({"cluster": None}, 1),
        ({"cluster": 3}, 1),
        ({"cluster": 1}, 1),
        ({"segment_label": "unknown"}, 1),
        ({"cluster": 1, "segment_label": "High frequency"}, 0),
        ({"cluster": 2, "segment_label": "Medium frequency"}, 0),
    ],
)
def test_staged_predictions_require_valid_model_outputs(change, expected):
    import math

    checks = SOURCE.split("count(DISTINCT customer_id) unique_ids,", 1)[1].split(") bad", 1)[0]
    checks = checks.split("count_if(", 1)[1]
    checks = checks.replace("<=>", "IS").replace("CAST('Infinity' AS DOUBLE)", "float_infinity()")
    fields = {
        **RECEIPT,
        "tenure_days": None,
        "scoring_run_id": "score",
        "segment_label": "Low frequency", "cluster": 0,
        "churn_probability": .75,
        "churn_predicted": 1,
        "anomaly_score_raw": .1,
        "is_anomaly": 1,
        **change,
    }
    values = ", ".join(f":row_{name} AS {name}" for name in fields)
    args = {**PARAMS, "uses_tenure": False, "run": "score",
            "label0": "Low frequency", "label1": "High frequency", "label2": "Medium frequency",
            **{"row_" + k: v for k, v in fields.items()}}
    with sqlite3.connect(":memory:") as conn:
        conn.create_function("isnan", 1, lambda value: value is not None and math.isnan(value))
        conn.create_function("float_infinity", 0, lambda: float("inf"))
        assert conn.execute(f"SELECT {checks} FROM (SELECT {values})", args).fetchone() == (expected,)
