# Retail historical Bronze bootstrap recovery

A new catalog initializes the deterministic historical snapshot. An existing complete catalog is adopted in place after the Bronze notebook checks its tables and historical source data.

The Bronze notebook reads at most two snapshot receipts and stops if it finds more than one, an unknown status, or an invalid anchor. An unfinished receipt may resume the original initialization when it has the expected historical row count, no completion timestamps, and no evidence of later ingestion. Any daily or expanded ingestion receipt, or a historical certification receipt, prevents a missing or unfinished snapshot receipt from authorizing a rebuild.

If the bootstrap check stops, inspect the existing tables and the ingestion manifest. Recover the correct receipt using existing operational evidence before retrying. The regular daily workflow uses the existing completed receipt and continues with incremental ingestion.
