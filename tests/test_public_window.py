"""Publication tests use generated rows and a simulated SQL transport, with no secrets."""
import json
import os
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from email.message import Message
from unittest.mock import patch

from public_data import refresh as runner

SHA = "c" * 40
ROWS = [{"code": "a"}, {"code": "b"}]
OK = [["2", "2", "2", "true"]]


class PublicWindowTests(unittest.TestCase):
    def test_no_unreviewed_network_target(self):
        with patch.object(runner, "request_json") as send:
            for url in ("http://" + runner.source.HOST, "https://user@" + runner.source.HOST,
                        "https://" + runner.source.HOST + ".invalid"):
                with self.assertRaises(ValueError):
                    runner.fetch(url)
            with patch.dict(os.environ, {"DATABRICKS_HOST": "https://example.invalid"}):
                with self.assertRaises(ValueError):
                    runner.statement("SELECT 1")
            send.assert_not_called()

    def test_reordering_does_not_issue_another_snapshot(self):
        self.assertEqual(runner.pack(ROWS), runner.pack(ROWS[::-1]))
        self.assertNotEqual(runner.pack(ROWS), runner.pack(ROWS[:1]))
        for rows in [[], [None], [{}], ROWS * 2, [{"n": float("nan")}], ROWS * runner.MAX_ROWS]:
            with self.assertRaises(ValueError):
                runner.pack(rows)

    def test_incomplete_or_stale_candidate_is_never_installed(self):
        now = datetime.now(timezone.utc)
        with patch.object(runner, "install") as install, patch.object(runner, "statement") as sql:
            for offset in (-31, 4):
                with self.assertRaises(ValueError):
                    runner.publish(ROWS, (now + timedelta(minutes=offset)).isoformat(), SHA)
            sql.assert_not_called()
            for invalid in ([], [["2", "1", "1", "true"]], [["2", "2", "0", "true"]],
                            [["2", "2", "2", "false"]], OK * 2):
                sql.return_value = invalid
                with self.assertRaises(ValueError):
                    runner.publish(ROWS, now.isoformat(), SHA)
            install.assert_not_called()

    def test_gold_must_match_the_declared_projection_even_if_sql_flag_is_true(self):
        for count in ("1", "02", "+2", None):
            with self.subTest(count=count), self.assertRaises(ValueError):
                runner.verify([["2", "2", count, "true"]], 2)

    def test_window_expiring_during_setup_is_not_inserted(self):
        now = datetime.now(timezone.utc)
        with patch.object(runner, "datetime", wraps=datetime) as timer, patch.object(
                runner, "install"), patch.object(runner, "preflight", return_value=OK), patch.object(
                runner, "statement") as submit:
            timer.now.side_effect = [now, now + timedelta(minutes=2)]
            with self.assertRaisesRegex(ValueError, "Stale"):
                runner.publish(ROWS, (now - timedelta(minutes=29)).isoformat(), SHA)
            submit.assert_not_called()

    def test_foreign_objects_stop_bootstrap(self):
        for existing in (([], [["another project"]]), ([], [[runner.MARKER]], [["gold", None]])):
            with patch.object(runner, "statement", side_effect=existing) as sql:
                with self.assertRaises(ValueError):
                    runner.install()
                self.assertEqual(sql.call_count, len(existing))

    def test_sql_bindings_and_post_commit_reconciliation(self):
        now = datetime.now(timezone.utc).isoformat()
        rows = [{"value": "'; SELECT 9 --"}]
        expected = [["1", "1", "1", "true"]]
        snapshot = runner.digest(runner.pack(rows))
        for observed in (snapshot, "incorrect"):
            proof = [[snapshot, observed, SHA, now, runner.source.SOURCE_NAME, runner.source.SOURCE_URL]]
            with patch.object(runner, "install"), patch.object(runner, "statement",
                    side_effect=[expected, [], expected, proof]) as sql:
                if observed == snapshot:
                    runner.publish(rows, now, SHA)
                else:
                    with self.assertRaises(ValueError):
                        runner.publish(rows, now, SHA)
                insert, parameters = sql.call_args_list[1].args
                self.assertNotIn("SELECT 9", insert)
                self.assertEqual(parameters["id"], snapshot)
                self.assertEqual(json.loads(json.loads(parameters["payload"])[0]), rows[0])

    def test_dashboard_sources_are_local_public_views(self):
        paths = [path for path in Path(runner.__file__).parent.glob("*.lvdash.json")
                 if not path.name.endswith("_history.lvdash.json")]
        self.assertEqual(len(paths), 1)
        dashboard = json.loads(paths[0].read_text())
        datasets = {item["name"]: item for item in dashboard["datasets"]}
        referenced = set()
        for page in dashboard["pages"]:
            source = {"Current": runner.SCHEMA + ".gold",
                      "History": runner.SCHEMA + "_history.observations"}[page["displayName"]]
            for entry in page["layout"]:
                for widget_query in entry["widget"].get("queries", []):
                    name = widget_query["query"]["datasetName"]
                    referenced.add(name)
                    query = "".join(datasets[name]["queryLines"]).replace("`", "")
                    self.assertIn(source, query)
                    self.assertTrue(query.startswith(("SELECT ", "WITH ")))
        self.assertEqual(referenced, set(datasets))

    def test_fetch_keeps_full_decimal_precision_for_validation(self):
        from decimal import Decimal
        from types import SimpleNamespace
        from unittest.mock import MagicMock

        context = MagicMock()
        context.__enter__.return_value = SimpleNamespace(status=200, headers=Message(), read=lambda _: b'{"amount": 1000000000.00000001}')
        with patch.object(runner, "build_opener") as opener:
            opener.return_value.open.return_value = context
            parsed = runner.fetch(runner.source.FEED_URL)
        self.assertEqual(parsed["amount"], Decimal("1000000000.00000001"))

    def test_changed_stage_payload_cannot_publish_even_with_matching_revision(self):
        from tempfile import TemporaryDirectory

        with TemporaryDirectory() as directory, patch.dict(os.environ, {
            "RUNNER_TEMP": directory, "GITHUB_SHA": SHA, "GITHUB_REF": "refs/heads/main",
        }), patch.object(runner, "publish") as publish:
            path = Path(directory) / "public-window.json"
            at = datetime.now(timezone.utc).isoformat()
            valid_digest = runner.staged_window_digest(ROWS, at, SHA)
            other_instant = (datetime.fromisoformat(at) - timedelta(seconds=1)).isoformat()
            for staged in ((at, [{"code": "changed"}], SHA), (other_instant, ROWS, SHA),
                           (at, ROWS, "e" * 40)):
                path.write_text(runner.encode([*staged, valid_digest]), encoding="utf-8")
                os.environ["FETCH_SNAPSHOT_SHA256"] = runner.digest(path.read_text())
                with self.assertRaisesRegex(ValueError, "receipt digest"):
                    runner.main("publish")
            publish.assert_not_called()
            path.write_text(runner.encode([at, ROWS, SHA, valid_digest]), encoding="utf-8")
            os.environ["FETCH_SNAPSHOT_SHA256"] = runner.digest(path.read_text())
            runner.main("publish")
            publish.assert_called_once_with(ROWS, at, SHA)

    def test_readback_rejects_same_content_from_a_later_window_or_wrong_commit(self):
        now = datetime.now(timezone.utc)
        observed = now - timedelta(minutes=10)
        digest = runner.digest(runner.pack(ROWS))
        for stamp, revision in ((now, SHA), (observed, "e" * 40),
                                (observed - timedelta(minutes=1), "e" * 40)):
            with self.subTest(stamp=stamp, revision=revision), patch.object(runner, "install"), patch.object(
                runner, "statement", side_effect=[OK, [], OK, [[digest, digest, revision, stamp.isoformat(), runner.source.SOURCE_NAME, runner.source.SOURCE_URL]]],
            ):
                if stamp < observed:
                    runner.publish(ROWS, observed.isoformat(), SHA)
                else:
                    with self.assertRaisesRegex(ValueError, "snapshot readback"):
                        runner.publish(ROWS, observed.isoformat(), SHA)

    def test_stage_receipt_read_is_bounded_before_json_parsing(self):
        from tempfile import TemporaryDirectory

        with TemporaryDirectory() as directory, patch.dict(os.environ, {"RUNNER_TEMP": directory}):
            path = Path(directory) / "public-window.json"
            path.write_bytes(b"x" * (runner.MAX_SIZE + 513))
            with self.assertRaisesRegex(ValueError, "size bound"):
                runner.main("publish")

    def test_matching_comment_cannot_adopt_external_table_or_nonview(self):
        bronze_comment = runner.MARKER + " " + runner.digest(runner.definitions(runner.SCHEMA + ".")["bronze"])
        for current in (
            [["snapshots", runner.MARKER, "EXTERNAL", "DELTA"]],
            [["snapshots", runner.MARKER, "MANAGED", "PARQUET"]],
            [["bronze", bronze_comment, "MANAGED", "DELTA"]],
            [["bronze", bronze_comment, "VIEW", None]] * 2,
        ):
            with self.subTest(current=current), patch.object(runner, "statement", side_effect=[
                [], [[runner.MARKER]], current,
            ]) as sql:
                with self.assertRaisesRegex(ValueError, "Unrecognized object"):
                    runner.install()
                self.assertEqual(sql.call_count, 3)

    def test_receipt_query_checks_attribution_and_retains_tied_latest_rows(self):
        import sqlite3
        now = datetime.now(timezone.utc).isoformat()
        digest = runner.digest(runner.pack(ROWS))
        with sqlite3.connect(":memory:") as db:
            db.create_function("sha2", 2, lambda payload, bits: runner.digest(payload))
            db.execute("CREATE TABLE snapshots(snapshot_id,payload,source_revision,observed_at,source_name,source_url)")
            def query(sql, *args):
                if sql.startswith("INSERT"):
                    return []
                if "sha2(" not in sql:
                    return OK
                return [list(r) for r in db.execute(sql.replace(runner.SCHEMA + ".", ""))]

            for name, url, copies in (("other", runner.source.SOURCE_URL, 1),
                                      (runner.source.SOURCE_NAME, "other", 1),
                                      (runner.source.SOURCE_NAME, runner.source.SOURCE_URL, 2)):
                db.execute("DELETE FROM snapshots")
                db.executemany("INSERT INTO snapshots VALUES (?,?,?,?,?,?)",
                               [(digest, runner.pack(ROWS), SHA, now, name, url)] * copies)
                with self.subTest(name=name, url=url, copies=copies), patch.object(runner, "install"), patch.object(
                    runner, "statement", side_effect=query
                ), self.assertRaisesRegex(ValueError, "snapshot readback"):
                    runner.publish(ROWS, now, SHA)

    def test_current_snapshot_with_invalid_or_future_time_is_rejected(self):
        now = datetime.now(timezone.utc).isoformat()
        digest = runner.digest(runner.pack(ROWS))
        for bad_time in ("not-a-timestamp", (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()):
            with self.subTest(bad_time=bad_time), patch.object(runner, "install"), patch.object(
                runner, "statement", side_effect=[OK, [], OK, [[digest, digest, SHA, bad_time, runner.source.SOURCE_NAME, runner.source.SOURCE_URL]]],
            ):
                with self.assertRaisesRegex(ValueError, "snapshot readback"):
                    runner.publish(ROWS, now, SHA)

    def test_fetch_rejects_duplicate_nested_json_fields_and_nonstandard_constants(self):
        from types import SimpleNamespace
        from unittest.mock import MagicMock

        for body in (b'{"items":[{"price":2,"price":3}]}', b'{"items":[{"price":NaN}]}'):
            with self.subTest(body=body), patch.object(runner, "build_opener") as opener:
                context = MagicMock()
                context.__enter__.return_value = SimpleNamespace(status=200, headers=Message(), read=lambda _: body)
                opener.return_value.open.return_value = context
                with self.assertRaisesRegex(ValueError, "Duplicate public JSON field|Nonfinite public JSON number"):
                    runner.fetch(runner.source.FEED_URL)

    def test_staged_window_size_is_checked_in_bytes_not_unicode_characters(self):
        from tempfile import TemporaryDirectory

        with TemporaryDirectory() as directory, patch.dict(os.environ, {"RUNNER_TEMP": directory}):
            path = Path(directory) / "public-window.json"
            path.write_text("é" * (runner.MAX_SIZE // 2 + 513), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "size bound"):
                runner.main("publish")

    def test_matching_view_comment_cannot_certify_different_definition(self):
        definitions = runner.definitions(runner.SCHEMA + ".")
        existing = [[name, runner.MARKER + " " + runner.digest(query), "VIEW", "UNKNOWN_DATA_SOURCE_FORMAT"]
                    for name, query in definitions.items()]
        existing.append(["snapshots", runner.MARKER, "MANAGED", "DELTA"])
        expected = [[name, query.strip()] for name, query in definitions.items()]
        for definitions_info in ([], expected[:-1], [*expected[:-1], ["gold", "SELECT 1"]],
                                 [*expected[:-1], ["gold", None]], expected + [expected[0]]):
            with self.subTest(definitions_info=definitions_info), patch.object(
                runner, "statement", side_effect=[[], [[runner.MARKER]], existing, definitions_info],
            ) as sql:
                with self.assertRaisesRegex(ValueError, "view definitions"):
                    runner.install()
                self.assertEqual(sql.call_count, 4)
        with patch.object(runner, "statement", side_effect=[[], [[runner.MARKER]], existing, expected]) as sql:
            runner.install()
            self.assertEqual(sql.call_count, 4)

    def test_only_reviewed_feed_path_and_query_can_be_requested(self):
        with patch.object(runner, "request_json") as request:
            for path in ("/api/v1/locations", "/api/v1/prices?size=10000", "//api/v1/prices"):
                with self.assertRaisesRegex(ValueError, "Unexpected public endpoint"):
                    runner.fetch("https://" + runner.source.HOST + path)
            request.assert_not_called()

    def test_sql_decoder_rejects_finite_looking_number_that_overflows(self):
        with self.assertRaisesRegex(ValueError, "Nonfinite"):
            runner.decode_json(b'{"nested":[1e999]}')

    def test_rows_cannot_certify_inconsistent_sql_schema(self):
        doc = {"manifest": {"format": "JSON_ARRAY", "schema": {"column_count": 2}},
               "result": {"data_array": [["one"]]}}
        with self.assertRaisesRegex(RuntimeError, "incomplete"):
            runner.complete_rows(doc)
        doc["manifest"]["schema"]["column_count"] = 1
        self.assertEqual(runner.complete_rows(doc), [["one"]])
        doc["manifest"]["format"] = "ARROW_STREAM"
        with self.assertRaisesRegex(RuntimeError, "incomplete"):
            runner.complete_rows(doc)

    def test_fetch_requires_the_protected_revision_before_contacting_upstream(self):
        from tempfile import TemporaryDirectory

        for staged in ({"GITHUB_REF": "refs/heads/main", "GITHUB_SHA": "bad"},
                       {"GITHUB_REF": "refs/heads/experimental", "GITHUB_SHA": SHA}):
            with (
                self.subTest(staged=staged),
                TemporaryDirectory() as directory,
                patch.dict(os.environ, {"RUNNER_TEMP": directory, **staged}),
                patch.object(runner.source, "feed", return_value=ROWS) as feed,
            ):
                with self.assertRaisesRegex(ValueError, "Unexpected source revision"):
                    runner.main("fetch")
                feed.assert_not_called()
