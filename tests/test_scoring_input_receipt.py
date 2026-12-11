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
