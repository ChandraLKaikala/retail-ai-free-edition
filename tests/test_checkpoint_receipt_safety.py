"""Fail-closed Spark file receipt checks; no Databricks credentials needed."""
import json
from pathlib import Path
import runpy

import pytest

POLICY = runpy.run_path(str(Path(__file__).resolve().parents[1]
                            / "RetailAI_EndToEnd_Lakehouse/retail_stream_policy.py"))
offset = POLICY["committed_source_offset"]
processed = POLICY["processed_landing_files"]


def receipt(path="/landing/a.json", batch=0):
    return json.dumps({"path": path, "batchId": batch})


def read(lines):
    return lambda _: "v1\n" + "\n".join(lines)


def test_duplicate_json_keys_and_nonobject_receipts_fail_closed():
    for raw in ('{"logOffset":0,"logOffset":1}', '[]'):
        with pytest.raises(ValueError):
            offset("v1\n{}\n" + raw)
    for raw in ('{"path":"/landing/a.json","path":"/landing/b.json","batchId":0}', 'null'):
        with pytest.raises(ValueError):
            processed(0, ["0"], read([raw]))


def test_source_offset_metadata_must_be_valid_object():
    for raw in ("invalid", "[]", '{"a":1,"a":2}'):
        with pytest.raises(ValueError):
            offset("v1\n" + raw + '\n{"logOffset":0}')
    assert offset('v1\n{}\n{"logOffset":0}') == 0


def test_numeric_and_compacted_log_receipts_match_log_boundary():
    for name, batch in (("1.compact", 2), ("2", 0)):
        logs = {"1.compact": "v1\n" + receipt(batch=0),
                "2": "v1\n" + receipt("/landing/b.json", 2)}
        logs[name] = "v1\n" + receipt(batch=batch)
        with pytest.raises(ValueError, match="invalid source entry"):
            processed(2, logs, logs.__getitem__)


def test_rejects_ambiguous_or_foreign_uri():
    for path in ("https://other/landing/a.json", "dbfs://other/landing/a.json",
                 "dbfs:/landing/a.json?query=1", "dbfs:/landing/a.json#fragment",
                 "landing/a.json"):
        with pytest.raises(ValueError, match="landing path"):
            processed(0, ["0"], read([receipt(path)]))


def test_rejects_traversal_and_unsafe_decoded_path_without_expected_parent():
    for path in ("/landing/../landing/a.json", "/landing/%2e%2e/a.json",
                 "/landing/%00a.json", "/landing/%5ca.json", "/landing/./a.json"):
        with pytest.raises(ValueError, match="expected landing"):
            processed(0, ["0"], read([receipt(path)]))


def test_duplicate_receipt_even_for_same_path_is_ambiguous():
    with pytest.raises(ValueError, match="Ambiguous landing"):
        processed(0, ["0"], read([receipt(), receipt()]))


def test_receipt_budget_is_enforced_before_processing_more_records():
    globals_dict = processed.__globals__
    previous = globals_dict["MAX_SOURCE_RECEIPTS"]
    try:
        globals_dict["MAX_SOURCE_RECEIPTS"] = 2
        with pytest.raises(ValueError, match="receipt budget"):
            processed(0, ["0"], read([receipt("/landing/" + str(i) + ".json") for i in range(3)]))
    finally:
        globals_dict["MAX_SOURCE_RECEIPTS"] = previous
