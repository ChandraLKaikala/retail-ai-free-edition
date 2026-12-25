# Retail historical Bronze bootstrap recovery

A new catalog initializes the deterministic historical snapshot. Before adding audit columns or inserting a snapshot receipt for an existing catalog, the Bronze notebook checks that all baseline tables are present and contain nonempty, unique, non-null historical keys. Historical order dates must parse, contain no future dates and cover every day between the earliest and latest date.

Tables without `_batch_id` contribute all their rows. Where the column exists, the check excludes daily and expanded batches. After adoption, certification repeats those checks on the resulting tables. If the initial checks fail, investigate the existing source data before retrying. A later write failure can still leave partial schema changes because these operations span multiple tables.

The Bronze notebook reads at most two snapshot receipts and stops if it finds more than one, an unknown status, or an invalid anchor. An unfinished receipt may resume the original initialization when it has the expected historical row count, no completion timestamps, and no evidence of later ingestion. Any daily or expanded ingestion receipt, or a historical certification receipt, prevents a missing or unfinished snapshot receipt from authorizing a rebuild.

If the bootstrap check stops, inspect the existing tables and the ingestion manifest. Recover the correct receipt using existing operational evidence before retrying. The regular daily workflow uses the existing completed receipt and continues with incremental ingestion.
