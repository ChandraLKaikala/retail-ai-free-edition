"""Check supported serverless notebook patterns and surface costly operations for review."""

import ast
from pathlib import Path
import re
import unittest


ROOT = Path(__file__).resolve().parents[1]
SOURCE_DIRS = ['RetailAI_EndToEnd_Lakehouse']
SPARK_ATTRIBUTES = {
    "rdd", "sparkContext", "_jvm", "_jdf", "_jsparkSession", "_jsc",
}
SPARK_CALLS = {
    "cache", "persist", "unpersist", "createOrReplaceGlobalTempView", "createGlobalTempView",
}
CLASSIC_IMPORTS = {"pyspark.rdd", "pyspark.context", "pyspark.core.rdd", "pyspark.core.context"}
VACUUM_RETENTION = re.compile(r"\bVACUUM\b[^;\n]*?\bRETAIN\s+(\d+)\s+HOURS?\b", re.I)
RETENTION_BYPASS = re.compile(r"retentionDurationCheck\.enabled\s*(?:=|\s)\s*['\"]?false\b", re.I)
DBFS_ROOT = re.compile(r"^(?:dbfs:/|/dbfs/)(?!Volumes(?:/|$))", re.I)


def strings(node):
    return [part.value for part in ast.walk(node) if isinstance(part, ast.Constant)
            and isinstance(part.value, str)]


def sql_findings(source, lineno):
    findings = []
    if any(int(hours) < 168 for hours in VACUUM_RETENTION.findall(source)):
        findings.append((lineno, "VACUUM retention below seven days"))
    if RETENTION_BYPASS.search(source):
        findings.append((lineno, "Delta retention safety check disabled"))
    return findings


def explicit_limit(receiver):
    """Recognize a direct positive literal limit; other bounds need domain review."""
    while isinstance(receiver, ast.Call) and isinstance(receiver.func, ast.Attribute):
        if receiver.func.attr == "limit" and len(receiver.args) == 1:
            bound = receiver.args[0]
            return isinstance(bound, ast.Constant) and type(bound.value) is int and bound.value > 0
        receiver = receiver.func.value
    return False


def notebook_findings(source):
    violations, review = [], []
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr in SPARK_ATTRIBUTES:
            violations.append((node.lineno, f"unsupported Spark access: {node.attr}"))
        if isinstance(node, ast.ImportFrom):
            if node.module in CLASSIC_IMPORTS or (
                node.module == "pyspark" and any(name.name in {"RDD", "SparkContext"} for name in node.names)
            ):
                violations.append((node.lineno, "unsupported classic Spark import"))
        if isinstance(node, ast.Import) and any(alias.name in CLASSIC_IMPORTS for alias in node.names):
            violations.append((node.lineno, "unsupported classic Spark import"))
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            violations.extend(sql_findings(node.value, node.lineno))
            if DBFS_ROOT.match(node.value):
                violations.append((node.lineno, "legacy DBFS root or mount dependency"))
        if not isinstance(node, ast.Call):
            continue
        attr = node.func.attr if isinstance(node.func, ast.Attribute) else None
        if attr == "create" and isinstance(node.func.value, ast.Attribute):
            if node.func.value.attr in {"warehouses", "sql_warehouses"}:
                violations.append((node.lineno, "additional SQL warehouse creation"))
        if attr in SPARK_CALLS:
            violations.append((node.lineno, f"unsupported Spark operation: {attr}"))
        if attr == "mode" and node.args and isinstance(node.args[0], ast.Constant):
            if str(node.args[0].value).lower() in {"error", "errorifexists", "default"}:
                violations.append((node.lineno, "unsupported serverless writer mode"))
        if attr == "trigger" and any(
            word.arg in {"continuous", "processingTime", "once"}
            or (word.arg == "availableNow" and isinstance(word.value, ast.Constant) and word.value.value is False)
            for word in node.keywords
        ):
            violations.append((node.lineno, "unsupported or unbounded streaming trigger"))
        if attr in {"mount", "mounts", "unmount", "refreshMounts"} and ast.unparse(node.func.value) == "dbutils.fs":
            violations.append((node.lineno, "legacy DBFS mount API"))
        if attr == "set" and len(node.args) >= 2:
            setting, value = node.args[:2]
            if "spark.databricks.delta.retentionDurationCheck.enabled" in strings(setting) and (
                isinstance(value, ast.Constant) and str(value.value).lower() == "false"
            ):
                violations.append((node.lineno, "Delta retention safety check disabled"))
        for keyword in node.keywords:
            if keyword.arg == "device" and isinstance(keyword.value, ast.Constant):
                if str(keyword.value.value).lower().startswith(("cuda", "gpu")):
                    violations.append((node.lineno, "mandatory GPU device"))
        if attr in {"collect", "toPandas", "toLocalIterator"} and not explicit_limit(node.func.value):
            review.append((node.lineno, attr))
        if attr == "crossJoin":
            review.append((node.lineno, attr))
    for number, line in enumerate(source.splitlines(), 1):
        if line.lstrip().startswith("# MAGIC "):
            violations.extend(sql_findings(line, number))
    return sorted(set(violations)), sorted(set(review))


class ServerlessCompatibilityTests(unittest.TestCase):
    def test_tracked_runtime_notebooks_and_sql(self):
        files = sorted({path for folder in SOURCE_DIRS for path in (ROOT / folder).rglob("*.py")})
        self.assertTrue(files, "No notebook sources found")
        failures, review_counts = [], {}
        for path in files:
            source = path.read_text(encoding="utf-8")
            for number, cell in enumerate(source.split("# COMMAND ----------"), 1):
                lines = cell.strip().splitlines()
                if lines and lines[0].strip() == "# MAGIC %md":
                    clean = all(not line.strip() or line.lstrip().startswith("#") for line in lines[1:])
                    if not clean:
                        failures.append(f"{path.relative_to(ROOT)} cell {number}: malformed Markdown cell")
            violations, review = notebook_findings(source)
            failures.extend(f"{path.relative_to(ROOT)}:{line}: {rule}" for line, rule in violations)
            for _, operation in review:
                review_counts[operation] = review_counts.get(operation, 0) + 1
        for path in sorted((ROOT / "sql").rglob("*.sql")):
            for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
                if not line.lstrip().startswith("--"):
                    failures.extend(f"{path.relative_to(ROOT)}:{n}: {rule}" for n, rule in sql_findings(line, number))
        self.assertEqual(failures, [], "\n".join(failures))
        if review_counts:
            print("Review driver/cardinality bounds:", ", ".join(
                f"{name}={count}" for name, count in sorted(review_counts.items())
            ))

    def test_known_unsupported_patterns_fail(self):
        cases = (
            "spark.sparkContext",
            "from pyspark import RDD",
            "import pyspark.core.context as context",
            "frame.rdd",
            "frame._jdf",
            "frame.persist()",
            "frame.write.mode('errorifexists').saveAsTable('demo')",
            "source.writeStream.trigger(processingTime='2 seconds').start()",
            "source.writeStream.trigger(continuous='1 second').start()",
            "source.writeStream.trigger(availableNow=False).start()",
            "dbutils.fs.mount('source', 'mount')",
            "spark.read.parquet('dbfs:/mnt/legacy')",
            "spark.sql('VACUUM demo RETAIN 24 HOURS')",
            "spark.conf.set('spark.databricks.delta.retentionDurationCheck.enabled', False)",
            "pipeline(device='cuda:0')",
            "workspace.warehouses.create(name='extra')",
        )
        for source in cases:
            with self.subTest(source=source):
                self.assertTrue(notebook_findings(source)[0])

    def test_supported_patterns_pass(self):
        source = """
source.writeStream.trigger(availableNow=True).start()
spark.read.parquet('dbfs:/Volumes/synthetic/gold/data')
spark.sql('VACUUM demo RETAIN 168 HOURS')
frame.limit(10).toPandas()
frame.write.mode('append').saveAsTable('demo')
"""
        self.assertEqual(notebook_findings(source), ([], []))

    def test_driver_and_join_candidates_are_reported(self):
        source = "left.crossJoin(right).collect()\nframe.limit(10).collect()\nframe.toPandas()"
        violations, review = notebook_findings(source)
        self.assertEqual(violations, [])
        self.assertEqual(review, [(1, "collect"), (1, "crossJoin"), (3, "toPandas")])


if __name__ == "__main__":
    unittest.main()
