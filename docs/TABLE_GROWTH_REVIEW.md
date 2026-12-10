# Retail table growth review

Run `python scripts/review_table_growth.py --warehouse-id <id>` against an existing SQL warehouse. The default catalog is `workspace`. The command returns one aggregate per table across ten named tables and exposes no individual predictions, customer IDs, or run IDs. It scans the selected date columns, so run it on demand. The output measures rows present by event or cutoff date. A time series of these reports is needed to measure net storage growth.

The 30-day window includes today and the previous 29 days. The older-than-365-day count excludes the date exactly 365 days ago. Future and missing dates are reported separately. The meaning of age varies by table. For example, sample and profile age uses the scoring cutoff, while manifest age uses batch start time.

Protect ingestion manifests used for replay, current predictions, model releases used for rollback, stream recovery evidence and historical summaries used for outcome or drift analysis. For old sampled predictions, run `scripts/review_ml_retention.py` to verify label maturity and matching summary evidence. Agree an audit window with the owner before changing quality, validation or pipeline history. Row age alone does not establish deletion eligibility.

Use the existing `09_maintenance.py` inspection path for its supported physical tables. It consults Delta file count and size before compaction and checks streaming health before eligible vacuum operations. The growth review does not run maintenance or change any table or schedule.
