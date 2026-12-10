"""Portfolio monitoring must distinguish failure, incomplete evidence and holds."""

from copy import deepcopy
from datetime import datetime, timedelta, timezone
from io import StringIO
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

import portfolio_monitor as monitor


class PortfolioMonitorTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 10, 5, tzinfo=timezone.utc)
        self.tick = self.now - timedelta(hours=3)
        self.resources = {}
        self.histories = {}
        for index, (project, identity) in enumerate(monitor.JOBS.items(), 1):
            self.resources[("jobs", identity)] = {
                "job_id": int(identity),
                "settings": {"max_concurrent_runs": 1, "timeout_seconds": 5000,
                             "schedule": {"quartz_cron_expression": "0 0 2 * * ?", "timezone_id": "UTC",
                                          "pause_status": "PAUSED" if project == "johnsnow" else "UNPAUSED"},
                             "parameters": [{"name": "marketplace_use_authorized", "default": "false"}]
                             if project == "johnsnow" else []},
            }
            self.histories[identity] = [] if project == "johnsnow" else [self.fake_run(index)]
        for project, identity in monitor.PIPELINES.items():
            self.resources[("pipelines", identity)] = {
                "pipeline_id": identity, "spec": {"serverless": True, "continuous": False}, "state": "IDLE",
                "latest_updates": [{"update_id": "11111111-1111-1111-1111-111111111111", "state": "COMPLETED",
                                    "creation_time": self.tick.isoformat()}],
            }
        self.resources[("apps", monitor.APP)] = {
            "name": monitor.APP, "compute_status": {"state": "STOPPED"}, "app_status": {"state": "UNAVAILABLE"},
        }
        self.get = Mock(side_effect=lambda kind, identity: deepcopy(self.resources[(kind, identity)]))
        self.history = Mock(side_effect=lambda identity, now: deepcopy(self.histories[identity]))
        self.identity = {"repository": monitor.REPOSITORY, "commit_sha": "a" * 40,
                         "workflow_run_id": "123", "workflow_run_attempt": "1"}

    def fake_run(self, identity, *, trigger="PERIODIC", result="SUCCESS", when=None):
        return {"run_id": identity, "start_time": int((when or self.tick).timestamp() * 1000),
                "trigger": trigger, "state": {"life_cycle_state": "TERMINATED", "result_state": result},
                "run_duration": 4500, "attempt_number": 0}

    def report(self):
        return monitor.collect(now=self.now, **self.identity, get_resource=self.get, get_history=self.history)

    def test_expected_provider_hold_and_optional_stopped_app_are_healthy(self):
        report = self.report()
        self.assertEqual((report["status"], report["core_status"]), ("healthy", "healthy"))
        self.assertEqual(report["jobs"][2]["reasons"], ["expected_provider_hold"])
        self.assertEqual(report["optional_app"]["reasons"], ["optional_app_stopped"])
        self.assertEqual(report["output_freshness"], "not_evaluated")
        self.assertEqual(report["model_acceptance"], "not_evaluated")
        self.assertEqual(self.get.call_count, 6)
        self.assertEqual(self.history.call_count, 3)

    def test_manual_success_does_not_hide_missed_schedule_or_scheduled_failure(self):
        retail = monitor.JOBS["retail"]
        self.histories[retail] = [self.fake_run(80, trigger="ONE_TIME")]
        report = self.report()
        self.assertEqual(report["status"], "alert")
        self.assertEqual(report["jobs"][0]["schedule_status"], "NO_SCHEDULED_RUN_OBSERVED")
        self.histories[retail].append(self.fake_run(79, result="FAILED"))
        report = self.report()
        self.assertEqual(report["jobs"][0]["schedule_status"], "UNSUCCESSFUL")
        self.assertEqual(report["jobs"][0]["last_scheduled_failure"]["run_id"], 79)

    def test_read_failure_is_unknown_and_all_other_resources_are_inspected(self):
        target = monitor.JOBS["retail"]
        def read(kind, identity):
            if identity == target:
                raise SystemExit("private credential must never be logged")
            return deepcopy(self.resources[(kind, identity)])
        self.get.side_effect = read
        report = self.report()
        self.assertEqual(report["status"], "unknown")
        self.assertEqual(report["jobs"][0]["reasons"], ["configuration_read_failed"])
        self.assertEqual(self.get.call_count, 6)
        self.assertEqual(self.history.call_count, 3)
        self.assertNotIn("private credential", json.dumps(report))

    def test_optional_app_failure_does_not_relabel_core_jobs(self):
        self.resources[("apps", monitor.APP)]["compute_status"]["state"] = "ERROR"
        report = self.report()
        self.assertEqual((report["status"], report["core_status"]), ("alert", "healthy"))
        def read(kind, identity):
            if kind == "apps":
                raise TimeoutError("never emit raw exception")
            return deepcopy(self.resources[(kind, identity)])
        self.get.side_effect = read
        report = self.report()
        self.assertEqual((report["status"], report["core_status"]), ("unknown", "healthy"))

    def test_provider_opt_in_unpause_or_active_run_alerts(self):
        identity = monitor.JOBS["johnsnow"]
        original = deepcopy(self.resources[("jobs", identity)])
        for kind in ("opt_in", "unpause", "running"):
            with self.subTest(kind=kind):
                self.resources[("jobs", identity)] = deepcopy(original)
                self.histories[identity] = []
                if kind == "opt_in":
                    self.resources[("jobs", identity)]["settings"]["parameters"][0]["default"] = "true"
                elif kind == "unpause":
                    self.resources[("jobs", identity)]["settings"]["schedule"]["pause_status"] = "UNPAUSED"
                else:
                    run = self.fake_run(88, trigger="ONE_TIME", result=None)
                    run["state"]["life_cycle_state"] = "RUNNING"
                    self.histories[identity] = [run]
                self.assertEqual(self.report()["jobs"][2]["status"], "alert")

    def test_unknown_numeric_or_future_run_evidence_does_not_pass(self):
        identity = monitor.JOBS["retail"]
        for change in ({"run_duration": True}, {"attempt_number": -1},
                       {"start_time": int((self.now + timedelta(seconds=1)).timestamp() * 1000)}):
            with self.subTest(change=change):
                self.histories[identity] = [{**self.fake_run(1), **change}]
                self.assertEqual(self.report()["jobs"][0]["status"], "unknown")

    def test_history_for_another_job_is_unknown(self):
        self.histories[monitor.JOBS["retail"]][0]["job_id"] = monitor.JOBS["careflow360"]
        self.assertEqual(self.report()["jobs"][0]["status"], "unknown")

    def test_allowlisted_metrics_preserve_zero_and_report_missing_values(self):
        identity = monitor.JOBS["retail"]
        self.histories[identity][0].update(run_duration=0, attempt_number=2, state_message="private detail")
        self.resources[("jobs", identity)]["settings"]["name"] = "private workspace path"
        report = self.report()
        record = report["jobs"][0]["latest_run"]
        self.assertEqual(record["run_duration"], 0)
        self.assertEqual(record["attempt_number"], 2)
        self.assertIsNone(record["execution_duration"])
        self.assertEqual(record["retry_observation"], "reported")
        self.assertNotIn("private", json.dumps(report))
        del self.histories[identity][0]["attempt_number"]
        self.assertEqual(self.report()["jobs"][0]["latest_run"]["retry_observation"], "not_reported")

    def test_pipeline_get_uses_iso_time_and_last_failed_update_alerts(self):
        identity = monitor.PIPELINES["retail"]
        self.resources[("pipelines", identity)]["latest_updates"][0]["state"] = "FAILED"
        report = self.report()
        self.assertEqual(report["pipelines"][0]["status"], "alert")
        self.assertEqual(report["pipelines"][0]["latest_update_created_at"], self.tick.isoformat())
        self.resources[("pipelines", identity)]["latest_updates"][0]["creation_time"] = 1796868000000
        self.assertEqual(self.report()["pipelines"][0]["status"], "unknown")

    def test_explicit_pipeline_unhealthy_state_alerts_even_when_idle(self):
        identity = monitor.PIPELINES["retail"]
        self.resources[("pipelines", identity)]["health"] = "UNHEALTHY"
        self.assertEqual(self.report()["pipelines"][0]["status"], "alert")

    def test_pipeline_future_duplicate_or_malformed_updates_are_unknown(self):
        identity = monitor.PIPELINES["retail"]
        valid = deepcopy(self.resources[("pipelines", identity)]["latest_updates"][0])
        for updates in ([valid, valid], [{**valid, "creation_time": "2026-12-11T00:00:00Z"}],
                        [{**valid, "state": {"secret": "do not copy"}}], [None]):
            with self.subTest(updates=updates):
                self.resources[("pipelines", identity)]["latest_updates"] = updates
                report = self.report()
                self.assertEqual(report["pipelines"][0]["status"], "unknown")
                self.assertNotIn("do not copy", json.dumps(report))

    def test_non_string_app_state_is_unknown_without_aborting(self):
        self.resources[("apps", monitor.APP)]["app_status"]["state"] = {"arbitrary": "text"}
        self.assertEqual(self.report()["optional_app"]["status"], "unknown")

    def test_identity_validation_precedes_all_reads(self):
        for changes in ({"commit_sha": "main"}, {"workflow_run_id": "0"},
                        {"repository": "other/repository"}, {"workflow_run_attempt": True}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                monitor.collect(now=self.now, **{**self.identity, **changes},
                                get_resource=self.get, get_history=self.history)
        self.get.assert_not_called()
        self.history.assert_not_called()

    def test_cli_saves_unknown_report_and_exits_nonzero(self):
        report = self.report()
        report.update(status="unknown", core_status="unknown")
        with TemporaryDirectory() as directory:
            output, summary = Path(directory) / "report.json", Path(directory) / "summary.md"
            with patch.dict(os.environ, {"DATABRICKS_HOST": monitor.WORKSPACE}), \
                    patch("sys.argv", ["portfolio_monitor.py", "--output", str(output), "--summary", str(summary)]), \
                    patch.object(monitor, "collect", return_value=report), patch("sys.stdout", new_callable=StringIO):
                self.assertEqual(monitor.main(), 1)
            self.assertEqual(json.loads(output.read_text())["status"], "unknown")
            self.assertIn("not evaluated", summary.read_text())


if __name__ == "__main__":
    unittest.main()
