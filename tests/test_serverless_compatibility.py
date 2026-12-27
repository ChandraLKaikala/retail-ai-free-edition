"""Check supported serverless notebook patterns and surface costly operations for review."""

import ast
from pathlib import Path
import re
import unittest


ROOT = Path(__file__).resolve().parents[1]
SOURCE_DIRS = ['RetailAI_EndToEnd_Lakehouse', 'extensions', 'scripts', 'synthetic', 'public_data']
SPARK_ATTRIBUTES = {
    "rdd", "RDD", "SparkContext", "sparkContext", "_jvm", "_jdf", "_jsparkSession", "_jsc", "_gateway",
}
SPARK_CALLS = {
    "cache", "persist", "unpersist", "createOrReplaceGlobalTempView", "createGlobalTempView",
}
CLASSIC_IMPORTS = {"pyspark.rdd", "pyspark.context", "pyspark.core.rdd", "pyspark.core.context"}
CATALOG_CACHE_CALLS = {"cacheTable", "uncacheTable", "clearCache"}
SQL_CACHE_COMMAND = re.compile(
    r"(?:^|;)\s*(?P<command>CACHE\s+(?:LAZY\s+)?TABLE|UNCACHE\s+TABLE|CLEAR\s+CACHE)\b",
    re.I | re.M,
)
VACUUM_RETENTION = re.compile(r"\bVACUUM\b[^;]*?\bRETAIN\s+(-?\d+(?:\.\d+)?)\s+HOURS?\b", re.I)
DYNAMIC_VACUUM_RETENTION = re.compile(r"\bVACUUM\b[^;]*?\bRETAIN\s+\{dynamic\}", re.I)
RETENTION_BYPASS = re.compile(r"retentionDurationCheck\.enabled\s*(?:=|\s)\s*['\"]?false\b", re.I)
DBFS_ROOT = re.compile(r"^(?:dbfs:/|/dbfs/)(?!Volumes(?:/|$))", re.I)

SQL_NON_CODE = re.compile(
    r"""/\*.*?\*/|--[^\n]*|'(?:''|\\.|[^'])*'|"(?:""|\\.|[^"])*"|`(?:``|[^`])*`""",
    re.S,
)
SQL_CROSS_JOIN = re.compile(r"\bCROSS\s+JOIN\b", re.I)


def sql_cardinality(source, lineno):
    code = SQL_NON_CODE.sub(lambda match: re.sub(r"[^\n]", " ", match[0]), source)
    return [(lineno + code.count("\n", 0, match.start()), "SQL CROSS JOIN")
            for match in SQL_CROSS_JOIN.finditer(code)]


def classic_module(module):
    return isinstance(module, str) and any(
        module == prefix or module.startswith(prefix + ".") for prefix in CLASSIC_IMPORTS
    )


def strings(node):
    return [part.value for part in ast.walk(node) if isinstance(part, ast.Constant)
            and isinstance(part.value, str)]


def sql_findings(source, lineno):
    findings = []
    for match in SQL_CACHE_COMMAND.finditer(source):
        line = lineno + source.count("\n", 0, match.start("command"))
        findings.append((line, "unsupported Spark SQL cache command"))
    for match in VACUUM_RETENTION.finditer(source):
        if float(match[1]) < 168:
            line = lineno + source.count("\n", 0, match.start())
            findings.append((line, "VACUUM retention below seven days"))
    if DYNAMIC_VACUUM_RETENTION.search(source):
        findings.append((lineno, "VACUUM retention must be an explicit reviewed literal"))
    if RETENTION_BYPASS.search(source):
        findings.append((lineno, "Delta retention safety check disabled"))
    return findings


def sql_template(node):
    """Preserve literal SQL fragments around interpolated identifiers."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return "".join(sql_template(part) for part in node.values)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        return sql_template(node.left) + sql_template(node.right)
    return "{dynamic}"


def explicit_limit(receiver):
    """Recognize a positive literal limit that still caps the collected rows."""
    while isinstance(receiver, ast.Call) and isinstance(receiver.func, ast.Attribute):
        operation = receiver.func.attr
        if operation == "limit":
            return (len(receiver.args) == 1 and not receiver.keywords
                    and isinstance(receiver.args[0], ast.Constant)
                    and type(receiver.args[0].value) is int and receiver.args[0].value > 0)
        if operation == "select":
            # String column names do not expand rows. Spark expressions might.
            if receiver.keywords or any(not isinstance(arg, ast.Constant) or not isinstance(arg.value, str)
                                        for arg in receiver.args):
                return False
        elif operation not in {"alias", "distinct", "drop", "dropDuplicates", "filter", "orderBy",
                              "sort", "where", "withColumnRenamed"}:
            return False
        receiver = receiver.func.value
    return False


def notebook_findings(source):
    violations, review = [], []
    tree = ast.parse(source)
    for node in ast.walk(tree):
        if isinstance(node, ast.Attribute) and node.attr in SPARK_ATTRIBUTES:
            violations.append((node.lineno, f"unsupported Spark access: {node.attr}"))
        if isinstance(node, ast.ImportFrom):
            if classic_module(node.module) or (
                node.module in {"pyspark", "pyspark.core"}
                and any(name.name in {"RDD", "SparkContext", "rdd", "context"} for name in node.names)
            ):
                violations.append((node.lineno, "unsupported classic Spark import"))
        if isinstance(node, ast.Import) and any(classic_module(alias.name) for alias in node.names):
            violations.append((node.lineno, "unsupported classic Spark import"))
        if isinstance(node, ast.Constant) and isinstance(node.value, str):
            violations.extend(sql_findings(node.value, node.lineno))
            if DBFS_ROOT.match(node.value):
                violations.append((node.lineno, "legacy DBFS root or mount dependency"))
        if not isinstance(node, ast.Call):
            continue
        attr = node.func.attr if isinstance(node.func, ast.Attribute) else None
        if (isinstance(node.func, ast.Name) and node.func.id == "getattr"
                and len(node.args) >= 2 and isinstance(node.args[1], ast.Constant)
                and isinstance(node.args[1].value, str) and isinstance(node.args[1].value, str) and node.args[1].value in SPARK_ATTRIBUTES):
            violations.append((node.lineno, "unsupported dynamic Spark access"))
        if attr == "sql" and node.args:
            expression = node.args[0]
            sql = sql_template(expression)
            review.extend(sql_cardinality(sql, expression.lineno))
            if isinstance(expression, (ast.JoinedStr, ast.BinOp)):
                violations.extend(sql_findings(sql, expression.lineno))
        if attr == "create" and isinstance(node.func.value, ast.Attribute):
            if node.func.value.attr in {"warehouses", "sql_warehouses"}:
                violations.append((node.lineno, "additional SQL warehouse creation"))
        if attr in CATALOG_CACHE_CALLS and isinstance(node.func.value, ast.Attribute):
            if node.func.value.attr == "catalog":
                violations.append((node.lineno, f"unsupported Spark catalog cache operation: {attr}"))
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
        devices = [keyword.value for keyword in node.keywords if keyword.arg == "device"]
        if attr == "to" or (attr == "device" and ast.unparse(node.func.value) == "torch"):
            devices.extend(node.args[:1])
        if attr == "cuda":
            violations.append((node.lineno, "mandatory GPU device"))
        if any(isinstance(device, ast.Constant) and str(device.value).lower().startswith(("cuda", "gpu"))
               for device in devices):
            violations.append((node.lineno, "mandatory GPU device"))
        if attr in {"collect", "toPandas", "toLocalIterator"} and not explicit_limit(node.func.value):
            review.append((node.lineno, attr))
        if attr == "crossJoin":
            review.append((node.lineno, attr))
    magic_sql = []
    in_sql_cell = False
    for line in source.splitlines():
        stripped = line.lstrip()
        if stripped.startswith("# MAGIC %sql"):
            in_sql_cell = True
            magic_sql.append(stripped.removeprefix("# MAGIC %sql"))
        elif in_sql_cell and stripped.startswith("# MAGIC"):
            magic_sql.append(stripped.removeprefix("# MAGIC"))
        else:
            in_sql_cell = False
            magic_sql.append("")
    sql = "\n".join(magic_sql)
    violations.extend(sql_findings(sql, 1))
    review.extend(sql_cardinality(sql, 1))
    return sorted(set(violations)), sorted(set(review))


def source_paths(root, suffix, folders=SOURCE_DIRS):
    return sorted({path for folder in folders for path in (root / folder).rglob(f"*{suffix}")})


class ServerlessCompatibilityTests(unittest.TestCase):
    def test_runtime_scan_covers_additional_roots(self):
        from tempfile import TemporaryDirectory

        with TemporaryDirectory() as temporary:
            root = Path(temporary)
            for folder in ("extensions", "scripts", "synthetic", "public_data"):
                directory = root / folder
                directory.mkdir()
                (directory / "bad.py").write_text("getattr(df, 'rdd')", encoding="utf-8")
                (directory / "bad.sql").write_text("CACHE TABLE values_table", encoding="utf-8")
            python_files = source_paths(root, ".py")
            sql_files = source_paths(root, ".sql", (*SOURCE_DIRS, "sql"))
            self.assertEqual(len(python_files), 4)
            self.assertEqual(len(sql_files), 4)
            for path in python_files:
                self.assertTrue(notebook_findings(path.read_text(encoding="utf-8"))[0])
            for path in sql_files:
                self.assertTrue(sql_findings(path.read_text(encoding="utf-8"), 1))

    def test_dynamic_spark_validation_checks_string_attributes(self):
        violations, _ = notebook_findings("getattr(df, 1)\ngetattr(df, 'rdd')")
        self.assertEqual(violations, [(2, "unsupported dynamic Spark access")])

    def test_tracked_runtime_notebooks_and_sql(self):
        files = source_paths(ROOT, ".py")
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
            for line, operation in review:
                if operation == "SQL CROSS JOIN":
                    print(f"Review {path.relative_to(ROOT)}:{line}: {operation}")
                review_counts[operation] = review_counts.get(operation, 0) + 1
        for path in source_paths(ROOT, ".sql", (*SOURCE_DIRS, "sql")):
            lines = path.read_text(encoding="utf-8").splitlines()
            sql = "\n".join("" if line.lstrip().startswith("--") else line for line in lines)
            failures.extend(f"{path.relative_to(ROOT)}:{n}: {rule}" for n, rule in sql_findings(sql, 1))
            for line, operation in sql_cardinality(sql, 1):
                print(f"Review {path.relative_to(ROOT)}:{line}: {operation}")
                review_counts[operation] = review_counts.get(operation, 0) + 1
        self.assertEqual(failures, [], "\n".join(failures))
        if review_counts:
            print("Review driver/cardinality bounds:", ", ".join(
                f"{name}={count}" for name, count in sorted(review_counts.items())
            ))

    def test_known_unsupported_patterns_fail(self):
        cases = (
            "spark.sparkContext",
            "from pyspark import RDD",
            "from pyspark.core import context",
            "import pyspark.rdd.internal",
            "getattr(frame, 'rdd')",
            "getattr(spark, 'sparkContext')",
            "pyspark.SparkContext()",
            "import pyspark.core.context as context",
            "frame.rdd",
            "frame._jdf",
            "frame.persist()",
            "spark.catalog.cacheTable('demo')",
            "spark.catalog.uncacheTable('demo')",
            "spark.catalog.clearCache()",
            "spark.sql('CACHE TABLE demo')",
            "spark.sql(f'CACHE LAZY TABLE {table}')",
            "spark.sql('UNCACHE TABLE IF EXISTS demo')",
            "spark.sql('CLEAR CACHE')",
            "# MAGIC %sql\n# MAGIC CACHE LAZY TABLE demo",
            "frame.write.mode('errorifexists').saveAsTable('demo')",
            "source.writeStream.trigger(processingTime='2 seconds').start()",
            "source.writeStream.trigger(continuous='1 second').start()",
            "source.writeStream.trigger(availableNow=False).start()",
            "dbutils.fs.mount('source', 'mount')",
            "spark.read.parquet('dbfs:/mnt/legacy')",
            "spark.sql('VACUUM demo RETAIN 24 HOURS')",
            "spark.sql(f'VACUUM {table} RETAIN 24 HOURS')",
            "spark.sql(f'VACUUM {table} RETAIN {hours} HOURS')",
            "spark.sql('VACUUM ' + table + ' RETAIN 167.5 HOURS')",
            "spark.sql('VACUUM demo RETAIN -1 HOURS')",
            "spark.conf.set('spark.databricks.delta.retentionDurationCheck.enabled', False)",
            "pipeline(device='cuda:0')",
            "device = torch.device('cuda')",
            "model.to('cuda:0')",
            "model.cuda()",
            "# MAGIC %sql\n# MAGIC VACUUM demo\n# MAGIC RETAIN 24 HOURS",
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
spark.sql("SELECT 'CLEAR CACHE' AS operation")
spark.sql('SELECT cache_table FROM demo')
client.clearCache()
spark.sql(f'VACUUM {table} RETAIN 168 HOURS')
spark.sql('VACUUM ' + table + ' RETAIN 168 HOURS')
frame.limit(10).toPandas()
frame.write.mode('append').saveAsTable('demo')
"""
        self.assertEqual(notebook_findings(source), ([], []))

    def test_sql_cache_guard_reports_statement_line(self):
        sql = "SELECT 'CACHE TABLE' AS label;\n\nuncache TABLE IF EXISTS demo"
        self.assertEqual(sql_findings(sql, 10), [(12, "unsupported Spark SQL cache command")])

    def test_sql_cross_joins_in_notebook_queries_and_cells_are_reported(self):
        source = (
            "spark.sql('SELECT * FROM left_table CROSS JOIN right_table')\n"
            'spark.sql(f"SELECT * FROM {target} CROSS /* deliberate */ JOIN sample")\n'
            "# MAGIC %sql\n"
            "# MAGIC SELECT 'CROSS JOIN' AS label FROM fixtures\n"
            "# MAGIC CROSS\n"
            "# MAGIC JOIN offsets -- CROSS JOIN in a comment\n"
        )
        self.assertEqual(notebook_findings(source),
                         ([], [(1, "SQL CROSS JOIN"), (2, "SQL CROSS JOIN"), (5, "SQL CROSS JOIN")]))

    def test_driver_and_join_candidates_are_reported(self):
        source = "left.crossJoin(right).collect()\nframe.limit(10).collect()\nframe.toPandas()"
        violations, review = notebook_findings(source)
        self.assertEqual(violations, [])
        self.assertEqual(review, [(1, "collect"), (1, "crossJoin"), (3, "toPandas")])

    def test_only_limits_that_survive_later_operations_bound_driver_reads(self):
        source = (
            'a.limit(1).join(b, "key").toPandas()\n'
            "a.limit(1).union(b).collect()\n"
            "a.limit(1).selectExpr('explode(items)').toLocalIterator()\n"
            "a.limit(1).select(F.explode('items')).collect()\n"
            "a.limit(1).withColumn('item', F.explode('items')).collect()\n"
            "a.limit(1).transform(expand).collect()\n"
            "a.join(b).limit(2).collect()\n"
            "a.limit(1).select('key', 'value').collect()\n"
            "a.limit(1).filter(pred).orderBy('key').alias('ordered').collect()\n"
        )
        self.assertEqual(notebook_findings(source), ([], [
            (1, "toPandas"), (2, "collect"), (3, "toLocalIterator"),
            (4, "collect"), (5, "collect"), (6, "collect"),
        ]))


if __name__ == "__main__":
    unittest.main()
