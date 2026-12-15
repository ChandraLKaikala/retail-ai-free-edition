# Retail table growth review

Run `python scripts/review_table_growth.py --warehouse-id <id>` against an existing SQL warehouse. The default catalog is `workspace`. The command returns one aggregate per table across ten named tables and exposes no individual predictions, customer IDs, or run IDs. It scans the selected date columns, so run it on demand. The output measures rows present by event or cutoff date. A time series of these reports is needed to measure net storage growth.

The 30-day window includes today and the previous 29 days. The older-than-365-day count excludes the date exactly 365 days ago. Future dates are reported separately. Null dates and non-null values that fail date conversion count as undated, so they cannot enter the calculated middle-age band. The meaning of age varies by table. For example, sample and profile age uses the scoring cutoff, while manifest age uses batch start time.

Protect ingestion manifests used for replay, current predictions, model releases used for rollback, stream recovery evidence and historical summaries used for outcome or drift analysis. For old sampled predictions, run `scripts/review_ml_retention.py` to verify label maturity and matching summary evidence. Agree an audit window with the owner before changing quality, validation or pipeline history. Row age alone does not establish deletion eligibility.

Use the existing `09_maintenance.py` inspection path for its supported physical tables. It consults Delta file count and size before compaction and checks streaming health before eligible vacuum operations. The growth review does not run maintenance or change any table or schedule.

Each table reports the SQL warehouse's measurement date and the 30–365-day band alongside the other disjoint age bands. Before returning results, the reviewer checks that all tables share one measurement date and that the earliest and latest dates land in the oldest and newest populated bands. Empty or entirely undated tables must have null date bounds. A malformed response fails the entire review.

The maintenance notebook preflights all mandatory physical Delta targets before its first mutation. It verifies the same table UUID immediately before each command and rechecks the streaming checkpoint before each streaming command, including VACUUM after compaction. The standalone read-only SQL deliberately omits the optional live streaming target. The bound job serializes its writers. Keep independent manual jobs and maintenance from overlapping, since an identity check by itself cannot lock a writer.

## Optional GenAI retention review (RET-045 / RET-060)

After confirming approved access to the existing optional tables, add `--include-genai` to the same command. This returns twelve aggregate rows: the ten core inventories plus `retail_genai.agent_interactions` by `created_at` and `retail_genai.evaluation_results` by `evaluated_at`. These fields match the schemas written by `05_genai_agent.py`. The default remains independent of optional table availability. Opting in requires both tables: a missing table, denied read, partial response or missing aggregate fails the review rather than reporting zero history. No prompt, response, customer or run payload is returned.

The output row count is fixed; the underlying date-column scans are not a hard compute or execution-time bound. Use existing approved warehouse capacity and run this inventory on demand. Local generated SQL fixtures establish aggregate and validation behavior only. They do not establish native table volumes, retained history or an approved retention policy.

The non-destructive retention proposal is to retain all GenAI evidence until the owner reviews the following evidence together:

1. Record both aggregate inventories, their common measurement date and the exact source revision. Preserve missing, invalid and future dates as unresolved evidence; do not classify them as old deletable rows.
2. Read the physical Delta table UUIDs, current versions and available retained versions. `evaluation_results` is the latest complete evaluation and is overwritten by the optional evaluator; its current row ages do not enumerate evaluation data retained by Delta time travel. `agent_interactions` merges stable authored evaluation identities. Neither inventory proves how many historical generations remain available.
3. Inventory the actual evaluation run receipts, views, dashboards, Apps, Genie configuration and any external or pinned historical readers. Review both `RESULTS_DASHBOARD.py` and the optional runtime acceptance in `07_runtime_validation.py` as known repository consumers; discover current live consumers and permissions separately. Counts alone cannot prove that evidence is unreferenced.
4. Agree the required audit, failed-run investigation, replay and rollback windows with the owner. The existing 30/365-day report bands are descriptive buckets, not a retention policy or permission to delete. Keep every referenced version and any unresolved failure evidence.
5. Only after those inputs are available, prepare a separate exact-table/version preview with a bounded proposed batch, protected references, recheck conditions and rollback limits. Obtain explicit approval before any history deletion, retention change, VACUUM or other maintenance. This script generates no deletion command and performs none of those operations.

If either optional table is absent, first establish whether the optional component has ever run and whether any archived or historical consumer exists. Do not initialize or recreate tables merely to complete the inventory. Native inspection and policy approval remain separate acceptance requirements.
