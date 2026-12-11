"""Offline exercise of Retail maintenance decisions."""
import ast
from pathlib import Path
from types import SimpleNamespace

SOURCE = Path(__file__).resolve().parents[1] / "RetailAI_EndToEnd_Lakehouse/09_maintenance.py"

def exercise(mode="weekly", verified=False, streaming=False, eligible=True, files=8, size=1024):
    calls = []
    def sql(statement):
        calls.append(statement)
        return SimpleNamespace(collect=lambda: [])
    tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
    node = next(item for item in tree.body if isinstance(item, ast.FunctionDef) and item.name == "maintain_table")
    scope = {"spark": SimpleNamespace(sql=sql)}
    exec(compile(ast.Module(body=[node], type_ignores=[]), "<maintenance>", "exec"), scope)
    table = "workspace.retail_gold.live_sales_minute" if streaming else "workspace.retail_ml.churn_predictions"
    actions = scope["maintain_table"](table, SimpleNamespace(numFiles=files, sizeInBytes=size),
                                      mode, "workspace.retail_gold.live_sales_minute", eligible, verified)
    return actions, calls

def test_default_does_not_delete_old_versions():
    actions, calls = exercise()
    assert actions == ["OPTIMIZE"]
    assert all("VACUUM" not in statement for statement in calls)

def test_explicit_retention_and_stream_recovery_both_required():
    assert exercise(verified=True, streaming=True, eligible=False) == ([], [])
    actions, calls = exercise(verified=True, streaming=True, eligible=True)
    assert actions == ["OPTIMIZE", "VACUUM"]
    assert calls[-1].endswith("RETAIN 168 HOURS")

def test_inspection_has_no_mutations_and_zero_files_does_not_divide():
    assert exercise(mode="inspect", verified=True) == ([], [])
    assert exercise(files=0) == ([], [])


def test_streaming_metadata_unavailability_does_not_block_other_tables():
    from types import SimpleNamespace

    import pytest

    tree = ast.parse(SOURCE.read_text(encoding="utf-8"))
    node = next(node for node in tree.body if getattr(node, "name", "") == "describe_maintenance_table")
    streaming = "workspace.retail_gold.live_sales_minute"
    unrelated = "workspace.retail_ml.churn_predictions"
    calls = []

    def sql(query):
        calls.append(query)
        if query.endswith(streaming):
            raise RuntimeError("Missing streaming table")
        return SimpleNamespace(first=lambda: SimpleNamespace(format="delta"))

    scope = {"spark": SimpleNamespace(sql=sql)}
    exec(compile(ast.Module(body=[node], type_ignores=[]), "<maintenance-detail>", "exec"), scope)
    describe = scope["describe_maintenance_table"]
    assert describe(streaming, "weekly", streaming, False) is None
    assert not calls
    assert describe(streaming, "inspect", streaming, False) is None
    assert describe(unrelated, "weekly", streaming, False).format == "delta"
    with pytest.raises(RuntimeError, match="Missing streaming table"):
        describe(streaming, "weekly", unrelated, True)
