"""Check the TableV2Spec and RenderFieldEncoding contract used by AI/BI."""
import json
from pathlib import Path
import unittest


TABLES = {
    "dashboards/retail_gold_explorer.lvdash.json": [
        "current_score_metrics",
        "forecast_accuracy_table",
        "customer_cohort_outcomes_table"
    ],
    "public_data/market_prices.lvdash.json": [
        "freshness",
        "price_table",
        "coverage",
        "price_detail"
    ],
    "public_data/price_history.lvdash.json": [
        "coverage",
        "price_detail"
    ]
}


class RenderingTests(unittest.TestCase):
    def test_public_overview_retains_history_queries_on_a_separate_tab(self):
        public = Path(__file__).resolve().parents[1] / "public_data"
        overview = json.loads((public / "market_prices.lvdash.json").read_text())
        history = json.loads((public / "price_history.lvdash.json").read_text())
        self.assertEqual([page["displayName"] for page in overview["pages"]], ["Current", "History"])
        self.assertEqual(overview["datasets"][-len(history["datasets"]):], history["datasets"])
        widgets = [item["widget"]["name"] for page in overview["pages"] for item in page["layout"]]
        self.assertEqual(len(widgets), len(set(widgets)))
        self.assertEqual(len(overview["pages"][1]["layout"]), len(history["pages"][0]["layout"]))

    def test_public_descriptions_survive_workspace_line_serialization(self):
        public = Path(__file__).resolve().parents[1] / "public_data"
        for path in public.glob("*.lvdash.json"):
            for page in json.loads(path.read_text())["pages"]:
                self.assertEqual(list(page), ["name", "displayName", "layout", "pageType", "layoutVersion"])
                for entry in page["layout"]:
                    text = entry["widget"].get("multilineTextboxSpec")
                    if text:
                        lines = text["lines"]
                        self.assertEqual(lines, "".join(lines).splitlines(keepends=True), path.name)

    def test_price_snapshot_time_is_distinct_from_poll_time(self):
        path = Path(__file__).resolve().parents[1] / "public_data/market_prices.lvdash.json"
        widgets = {item["widget"]["name"]: item["widget"] for item in json.loads(
            path.read_text())["pages"][0]["layout"]}
        columns = widgets["freshness"]["spec"]["encodings"]["columns"]
        labels = {column["fieldName"]: column["displayName"] for column in columns}
        self.assertEqual(labels["fetched_at"], "Snapshot first seen")
        self.assertIn("unchanged", "".join(widgets["scope"]["multilineTextboxSpec"]["lines"]))

    def test_all_tables_bind_the_requested_fields(self):
        for filename, names in TABLES.items():
            doc = json.loads((Path(__file__).resolve().parents[1] / filename).read_text())
            datasets = {d["name"] for d in doc["datasets"]}
            seen = []
            for page in doc["pages"]:
                for entry in page["layout"]:
                    widget = entry["widget"]
                    spec = widget.get("spec", {})
                    if spec.get("widgetType") != "table":
                        continue
                    seen.append(widget["name"])
                    with self.subTest(file=filename, widget=widget["name"]):
                        self.assertEqual(spec["version"], 2)
                        self.assertNotIn("invisibleColumns", spec)
                        fields = []
                        for ref in widget["queries"]:
                            query = ref["query"]
                            self.assertIn(query["datasetName"], datasets)
                            fields.extend(field["name"] for field in query["fields"])
                        columns = spec["encodings"]["columns"]
                        self.assertTrue(columns)
                        self.assertEqual(len(set(fields)), len(fields))
                        self.assertCountEqual([c["fieldName"] for c in columns], fields)
                        for column in columns:
                            self.assertEqual(set(column), {"fieldName", "displayName"})
                            self.assertTrue(column["displayName"].strip())
            self.assertCountEqual(seen, names)
