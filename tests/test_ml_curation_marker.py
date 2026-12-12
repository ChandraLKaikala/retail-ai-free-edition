"""Exercise the scoring notebook's publication reader with realistic marker results."""
import ast
import runpy
from pathlib import Path
from types import SimpleNamespace

import pytest

SOURCE = Path(__file__).parents[1] / "RetailAI_EndToEnd_Lakehouse/04_ml_training.py"
READ_PUBLICATION = runpy.run_path(str(SOURCE.with_name("retail_publication.py")))["read_publication"]
PUBLISHED = SimpleNamespace(publication_id="publication_42", status="PUBLISHED",
                            published_version="curation_v2", candidate_version="curation_v2",
                            batch_ids=None)


class MarkerSpark:
    def __init__(self, rows):
        self.rows = rows

    def table(self, _table):
        return SimpleNamespace(columns=["candidate_batch_ids"])

    def sql(self, statement, args=None):
        return SimpleNamespace(collect=lambda: self.rows[:2], first=lambda: next(iter(self.rows), None))


def read_from_notebook(rows):
    parsed = ast.parse(SOURCE.read_text())
    function = next(node for node in parsed.body if isinstance(node, ast.FunctionDef)
                    and node.name == "published_input")
    scope = {"spark": MarkerSpark(rows), "OPS": "workspace.retail_monitoring",
             "read_publication": READ_PUBLICATION}
    exec(compile(ast.Module(body=[function], type_ignores=[]), str(SOURCE), "exec"), scope)
    return scope["published_input"]()


@pytest.mark.parametrize("rows", [
    [],
    [PUBLISHED, PUBLISHED],
    [PUBLISHED, SimpleNamespace(**dict(vars(PUBLISHED), status="VERIFYING"))],
    [SimpleNamespace(**dict(vars(PUBLISHED), status="VERIFYING"))],
    [SimpleNamespace(**dict(vars(PUBLISHED), publication_id=" "))],
    [SimpleNamespace(**dict(vars(PUBLISHED), published_version=None))],
    [SimpleNamespace(**dict(vars(PUBLISHED), candidate_version="other_revision"))],
])
def test_rejects_ambiguous_or_incomplete_feature_lineage(rows):
    with pytest.raises(RuntimeError):
        read_from_notebook(rows)


def test_uses_the_verified_committed_input_identity():
    assert read_from_notebook([PUBLISHED]) == ("curation_v2", "publication_42")
