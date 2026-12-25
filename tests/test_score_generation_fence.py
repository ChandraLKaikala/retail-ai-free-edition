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


LIVE = {"table": ACTIVE, "table_id": "99999999-2222-3333-4444-555555555555", "version": 10}
COLUMNS = "segment_label scoring_run_id active_days_90d recency_days orders_30d tenure_days scoring_publication_id scoring_orders_version scoring_customers_version".split()


def commit_with_writer(current, exists, *, predecessor=LIVE, seen=LIVE, needs_upgrade=False):
    spark = MagicMock()
    spark.catalog.tableExists.return_value = exists
    spark.table.return_value.columns = [] if needs_upgrade else COLUMNS
    versions = iter(seen) if isinstance(seen, list) else None

    stages = iter(current) if isinstance(current, list) else None

    def observe(_, name):
        if name == STAGE:
            return next(stages) if stages else current
        assert name == ACTIVE
        return next(versions) if versions else seen

    scope = dict(spark=spark, stage_table=STAGE, active_table=ACTIVE,
                 active_predecessor=predecessor, table_pin=observe,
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
            commit_with_writer({**PIN, **mutation}, exists, predecessor=LIVE if exists else None)
    # Even a change after the final preflight cannot redirect the SELECT to the latest version.
    assert commit_with_writer(PIN, exists, predecessor=LIVE if exists else None).endswith(f"FROM {STAGE} VERSION AS OF 7")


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


@pytest.mark.parametrize("predecessor,seen", [
    (LIVE, {**LIVE, "version": 11}),
    (LIVE, {**LIVE, "table_id": "22222222-2222-3333-4444-555555555555"}),
    (None, LIVE), (LIVE, None),
])
def test_stable_stage_does_not_authorize_overwriting_an_intervening_active_writer(predecessor, seen):
    with pytest.raises(RuntimeError, match="active score"):
        commit_with_writer(PIN, seen is not None, predecessor=predecessor, seen=seen)


def test_only_the_expected_schema_upgrade_may_advance_the_predecessor():
    expected = {**LIVE, "version": 11}
    assert commit_with_writer(PIN, True, seen=[LIVE, expected, expected], needs_upgrade=True).startswith("INSERT OVERWRITE")
    for changed in [{**expected, "version": 12}, {**expected, "table_id": PIN["table_id"]}]:
        with pytest.raises(RuntimeError, match="active score"):
            commit_with_writer(PIN, True, seen=[LIVE, changed], needs_upgrade=True)


def test_staging_must_not_write_through_an_alias_of_the_active_table():
    candidate, spark = MagicMock(), MagicMock()
    spark.catalog.tableExists.return_value = True
    spark.sql.return_value.first.return_value = SimpleNamespace(id=LIVE["table_id"])
    scope = dict(candidate=candidate, spark=spark, active_predecessor=LIVE, stage_table=STAGE,
                 active_table=ACTIVE, table_pin=lambda _, table: LIVE if table == ACTIVE else {**PIN, "table_id": LIVE["table_id"]})
    stage = next(n for n in ast.parse(NOTEBOOK.read_text()).body if getattr(n, "name", "") == "stage_scores")
    exec(compile(ast.Module(body=[stage], type_ignores=[]), str(NOTEBOOK), "exec"), scope)
    with pytest.raises(RuntimeError, match="active score"):
        scope["stage_scores"]()
    assert not candidate.write.mock_calls


@pytest.mark.parametrize("exists,needs_upgrade", [(True, True), (True, False), (False, False)])
def test_staging_replacement_during_destination_preflight_cannot_publish(exists, needs_upgrade):
    # A different physical table can expose the same version number.
    replacement = {**PIN, "table_id": "dddddddd-2222-3333-4444-555555555555"}
    with pytest.raises(RuntimeError, match="staging"):
        commit_with_writer([PIN, replacement], exists, predecessor=LIVE if exists else None,
                           needs_upgrade=needs_upgrade, seen=[LIVE, {**LIVE, "version": 11}])


def test_active_generation_is_rechecked_after_stage_verification():
    mutated = {**LIVE, "version": LIVE["version"] + 1}
    with pytest.raises(RuntimeError, match="active score"):
        commit_with_writer(PIN, True, seen=[LIVE, mutated])


def test_score_commit_rechecks_published_input_after_destination_preflight():
    module = ast.parse(NOTEBOOK.read_text())
    function = next(n for n in module.body if getattr(n, "name", "") == "commit_stage")
    spark = MagicMock()
    spark.catalog.tableExists.return_value = True
    spark.table.return_value.columns = COLUMNS
    observations = iter([("v2", "receipt"), ("v2", "other")])
    scope = dict(spark=spark, stage_table=STAGE, active_table=ACTIVE, active_predecessor=LIVE,
                 table_pin=lambda _, table: LIVE if table == ACTIVE else PIN,
                 published_input=lambda: next(observations), curation_version="v2",
                 publication_id="receipt")
    exec(compile(ast.Module(body=[function], type_ignores=[]), str(NOTEBOOK), "exec"), scope)
    with pytest.raises(RuntimeError, match="Curation publication changed"):
        scope["commit_stage"](PIN)
    spark.sql.assert_not_called()


def test_score_staging_cannot_ignore_concurrent_active_update_when_stage_is_absent():
    candidate, spark = MagicMock(), MagicMock()
    spark.catalog.tableExists.side_effect = lambda table: table == ACTIVE
    scope = dict(candidate=candidate, spark=spark, active_predecessor=LIVE, stage_table=STAGE,
                 active_table=ACTIVE, table_pin=lambda *_: {**LIVE, "version": LIVE["version"] + 1})
    stage = next(n for n in ast.parse(NOTEBOOK.read_text()).body if getattr(n, "name", "") == "stage_scores")
    exec(compile(ast.Module(body=[stage], type_ignores=[]), str(NOTEBOOK), "exec"), scope)
    with pytest.raises(RuntimeError, match="active score"):
        scope["stage_scores"]()
    assert not candidate.write.mock_calls
