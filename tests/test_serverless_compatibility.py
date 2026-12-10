"""Catch notebook patterns observed to fail on Databricks serverless."""

import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE_DIRS = ['RetailAI_EndToEnd_Lakehouse']


def test_serverless_notebook_cells_and_writer_modes():
    files = [path for folder in SOURCE_DIRS for path in (ROOT / folder).glob("*.py")]
    assert files, "No notebook sources found"
    for path in files:
        source = path.read_text(encoding="utf-8")
        for number, cell in enumerate(source.split("# COMMAND ----------"), 1):
            lines = cell.strip().splitlines()
            if lines and lines[0].strip() == "# MAGIC %md":
                assert all(not line.strip() or line.lstrip().startswith("#") for line in lines[1:]), (path, number)
        for node in ast.walk(ast.parse(source)):
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and node.func.attr == "mode" and node.args
                    and isinstance(node.args[0], ast.Constant)):
                assert str(node.args[0].value).lower() not in {"error", "errorifexists", "default"}, (path, node.lineno)
