# Retail table growth review

Run `python scripts/review_table_growth.py --warehouse-id <id>` against an existing SQL warehouse. The default catalog is `workspace`. The command returns one aggregate per table across ten named tables and exposes no individual predictions, customer IDs, or run IDs. It scans the selected date columns, so run it on demand. The output measures rows present by event or cutoff date. A time series of these reports is needed to measure net storage growth.

The 30-day window includes today and the previous 29 days. The older-than-365-day count excludes the date exactly 365 days ago. Future dates are reported separately. Null dates and non-null values that fail date conversion count as undated, so they cannot enter the calculated middle-age band. The meaning of age varies by table. For example, sample and profile age uses the scoring cutoff, while manifest age uses batch start time.

Protect ingestion manifests used for replay, current predictions, model releases used for rollback, stream recovery evidence and historical summaries used for outcome or drift analysis. For old sampled predictions, run `scripts/review_ml_retention.py` to verify label maturity and matching summary evidence. Agree an audit window with the owner before changing quality, validation or pipeline history. Row age alone does not establish deletion eligibility.

Use the existing `09_maintenance.py` inspection path for its supported physical tables. It consults Delta file count and size before compaction and checks streaming health before eligible vacuum operations. The growth review does not run maintenance or change any table or schedule.

Each table reports the SQL warehouse's measurement date and the 30–365-day band alongside the other disjoint age bands. Before returning results, the reviewer checks that all tables share one measurement date and that the earliest and latest dates land in the oldest and newest populated bands. Empty or entirely undated tables must have null date bounds. A malformed response fails the entire review.

The maintenance notebook preflights all mandatory physical Delta targets before its first mutation. It verifies the same table UUID immediately before each command and rechecks the streaming checkpoint before each streaming command, including VACUUM after compaction. The standalone read-only SQL deliberately omits the optional live streaming target. The bound job serializes its writers. Keep independent manual jobs and maintenance from overlapping, since an identity check by itself cannot lock a writer.
