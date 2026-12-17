"""Interleave two synthetic score writers at the actual notebook commit boundary."""
import ast
from pathlib import Path
from types import SimpleNamespace
import runpy
from unittest.mock import MagicMock

import pytest

NOTEBOOK = Path(__file__).parents[1] / "RetailAI_EndToEnd_Lakehouse/04_ml_training.py"
STAGE = "workspace.retail_ml.score_staging"
ACTIVE = "workspace.retail_ml.churn_predictions"
PIN = {"table": STAGE, "table_id": "11111111-2222-3333-4444-555555555555", "version": 7}


def commit_with_writer(current, exists):
    spark = MagicMock()
    spark.catalog.tableExists.return_value = exists
    scope = dict(spark=spark, stage_table=STAGE, active_table=ACTIVE,
                 table_pin=lambda *_: current,
                 published_input=lambda: ("v2", "receipt"), curation_version="v2",
                 publication_id="receipt")
    commit = next(n for n in ast.parse(NOTEBOOK.read_text()).body if getattr(n, "name", "") == "commit_stage")
    exec(compile(ast.Module(body=[commit], type_ignores=[]), str(NOTEBOOK), "exec"), scope)
    scope["commit_stage"](PIN)
    return spark.sql.call_args.args[0]


@pytest.mark.parametrize("exists", [True, False])
def test_commit_cannot_publish_an_intervening_stage_write_or_table_replacement(exists):
    for mutation in ({"version": 8}, {"table_id": "22222222-2222-3333-4444-555555555555"}):
        with pytest.raises(RuntimeError, match="staging"):
            commit_with_writer({**PIN, **mutation}, exists)
    # Even a change after the final preflight cannot redirect the SELECT to the latest version.
    assert commit_with_writer(PIN, exists).endswith(f"FROM {STAGE} VERSION AS OF 7")


def test_summary_must_prove_exact_generation_not_just_nonempty_metrics():
    check = runpy.run_path(str(NOTEBOOK.with_name("retail_score_contract.py")))["verified_summary_count"]
    model = {"version": "3", "run_id": "training"}
    row = SimpleNamespace(scoring_run_id="score", model_version="3", model_run_id="training",
                          feature_cutoff="cutoff", scored_customers=10)
    args = ("score", model, "cutoff", 10)
    assert check([row], *args) == 10
    for rows in ([], [row, row]):
        with pytest.raises(RuntimeError, match="exactly one"):
            check(rows, *args)
    for field in vars(row):
        for invalid in (None, "other", 9, True):
            with pytest.raises(RuntimeError, match="published generation"):
                check([SimpleNamespace(**{**vars(row), field: invalid})], *args)
