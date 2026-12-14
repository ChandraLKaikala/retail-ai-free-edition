"""Keep generated Spark regressions mandatory in the credential-free CI job."""

import builtins
from pathlib import Path
import runpy
import tomllib

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]


def test_ci_requires_pinned_spark_java_and_loopback():
    workflow = yaml.load((ROOT / ".github/workflows/static-checks.yml").read_text(),
                         Loader=yaml.BaseLoader)
    steps = workflow["jobs"]["validate"]["steps"]
    java = [step for step in steps if step.get("uses", "").startswith("actions/setup-java@")]
    assert len(java) == 1
    assert java[0]["uses"] == "actions/setup-java@b6effb05e454b25005698d916606bdc6ffcbf961"
    assert java[0]["with"] == {"distribution": "temurin", "java-version": "17"}
    install = next(i for i, step in enumerate(steps)
                   if step.get("name") == "Install test-only dependencies")
    assert "pyspark==3.5.8" in steps[install]["run"]
    guard = next(i for i, step in enumerate(steps)
                 if step.get("name", "").startswith("Guard — required test dependencies"))
    assert "import pytest, yaml, pyspark" in steps[guard]["run"]
    tests = [(i, step) for i, step in enumerate(steps)
             if "python -m pytest" in step.get("run", "")]
    assert tests and all(install < guard < i for i, _ in tests)
    assert all(step.get("env", {}).get("SPARK_LOCAL_IP") == "127.0.0.1" for _, step in tests)


def test_spark_regressions_fail_if_required_dependency_is_missing(monkeypatch):
    original_import = builtins.__import__

    def without_pyspark(name, *args, **kwargs):
        if name == "pyspark" or name.startswith("pyspark."):
            raise ModuleNotFoundError("simulated missing required PySpark", name="pyspark")
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", without_pyspark)
    try:
        runpy.run_path(str(ROOT / "tests/test_audit_spark_transformations.py"))
    except ModuleNotFoundError as exc:
        assert exc.name == "pyspark"
    except pytest.skip.Exception:
        pytest.fail("Required Spark regressions must fail instead of silently skipping")
    else:
        pytest.fail("The Spark regression module did not require PySpark")


def test_secret_scanner_keeps_default_rules_and_only_verified_historical_exceptions():
    config = tomllib.loads((ROOT / ".gitleaks.toml").read_text())
    assert config.get("extend", {}).get("useDefault") is True
    assert not config.get("allowlist") and not config.get("allowlists")
    assert not config.get("rules"), "Custom rules must not replace the built-in detectors"
    fingerprints = [line for line in (ROOT / ".gitleaksignore").read_text().splitlines()
                    if line.strip() and not line.lstrip().startswith("#")]
    expected = {
        f"{commit}:docs/audit/2026-12-14/tested-source-digests.json:generic-api-key:{line}"
        for commit in ["6809b23d38b67a36ea604572456f69d408a93632",
                       "f2db67ce1b29c8365ed8ed6f827a9d2dd5d0f0d1"]
        for line in [14, 66]
    }
    assert len(fingerprints) == len(expected) and set(fingerprints) == expected
