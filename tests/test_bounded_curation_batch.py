"""Offline curation budget and date refresh guards."""
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / "RetailAI_EndToEnd_Lakehouse/02_silver_gold_pipeline.py").read_text(encoding="utf-8")

def test_pending_batch_budget_precedes_publication():
    assert "ORDER BY batch_id LIMIT {MAX_CURATION_BATCHES + 1}" in SOURCE
    assert SOURCE.index("if len(batches) > MAX_CURATION_BATCHES:") < SOURCE.index("begin_publication(spark")
    assert "MAX_CURATION_BATCHES = 1000" in SOURCE

def test_recency_refresh_checks_both_derived_dates():
    assert "OR NOT (days_since_last_order <=> datediff(current_date(), last_order_date))" in SOURCE
    assert "WHERE NOT (tenure_days <=> datediff(current_date(), registration_date))" in SOURCE
