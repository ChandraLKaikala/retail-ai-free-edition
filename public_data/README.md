# Public grocery price observations

This track uses community-reported grocery prices from **Open Food Facts Open Prices**, licensed under the Open Database License (ODbL) v1.0. Credit Open Food Facts Open Prices when redistributing the observations and follow the license terms for derivative databases. [Open Prices](https://prices.openfoodfacts.org/) · [ODbL v1.0](https://opendatacommons.org/licenses/odbl/1-0/)

Each refresh makes a single unauthenticated API request for the 100 most recently submitted observations. It includes records dated within the trailing 30 UTC calendar days, including the refresh date, and excludes duplicates identified by the source. Submission time controls which page is fetched. The dashboard’s observation date describes when the contributor observed the price. The dashboard shows `observed_at` as **Snapshot first seen**. It records the original fetch time of the current window and stays unchanged on identical retries. Check [scheduled runs](https://github.com/ChandraLKaikala/retail-ai-free-edition/actions/workflows/public-source-ingestion.yml?query=event%3Aschedule) for the latest automatic attempt. [Open Prices API feed](https://prices.openfoodfacts.org/api/v1/prices?size=100&order_by=-created)

The adapter checks the [Open Prices pagination contract](https://prices.openfoodfacts.org/api/schema) before filtering. It rejects missing or inconsistent totals, unexpected page numbers or sizes, incomplete pages, and malformed or self-referencing duplicate IDs. Every source row needs its own unique positive observation ID, including out-of-window prices and rows marked as duplicates. A rejected or empty window leaves the previous accepted snapshot visible.

Gold contains one row per included observation. `item_label` uses the public product barcode or category tag, and `country_code` can be null when the source omits it. `price` uses the reported currency and unit. `PRODUCT` is the reported price of a packaged product. Explicit units such as `KILOGRAM` preserve the reported basis. `UNSPECIFIED` marks a category observation with no reported unit. Compare prices only within the same currency, unit, and item. The snapshot reflects a limited set of contributions and supports price exploration.

The feed stores only the source observation identifier, observation date, country code, item identifiers, amount, currency, unit, discount flag, and snapshot provenance. It omits free-text labels, exact locations, proof and receipt details, and contributor information. Invalid current observations with malformed dates, amounts, required identifiers or unsupported explicit units cause the refresh to fail. Price literals are decoded as decimals from the source JSON. Duplicate JSON fields and nonstandard numeric constants reject the window. Category tags may contain Unicode letters and combining marks under the same bounded grammar used by the history projection. Country codes must be two ASCII letters before normalization.

The December 20, 2026 UTC adapter check returned 99 real observations dated November 28 through December 19 across seven currencies. This check verified the public fetch and normalization locally. GitHub validation and Databricks publication are tracked separately.

The synthetic end-to-end lakehouse remains the entry point for sales, inventory, streaming, and ML examples. [Retail AI project guide](../RetailAI_EndToEnd_Lakehouse/README.md)

## Refresh and recovery

The [public refresh](../.github/workflows/public-source-ingestion.yml) runs daily at 09:17 UTC and supports a manual dispatch on a validated main commit. GitHub checks the staged workflow source revision before requesting the exact reviewed public feed without Databricks credentials. The protected publish step binds the validated records as SQL parameters on the existing Free Edition serverless warehouse. This avoids reliance on outbound internet access from Databricks. Refreshes depend on upstream availability, Actions scheduling and compute quotas.

A successful refresh adds one content-identified window to the managed Delta table `workspace.retail_public.snapshots` if the content differs from the current window. The three views in that schema expose only the latest accepted window. Bronze expands the records, Silver applies types and Gold supplies the [dashboard draft](market_prices.lvdash.json). Open it in the synchronized Databricks Git folder and select the existing serverless warehouse. The draft stays private to existing authorized viewers.

The publisher verifies a staged receipt digest that covers the canonical payload, observation time, and protected source revision and runner file byte size before submitting SQL. It checks all three projections before inserting and reads back the payload digest and row counts afterward. A partial, malformed, or different-statement SQL response cannot certify publication. When supplied, the SQL format and schema column count must agree with the inline result. Numeric JSON values outside the decoder’s finite range are rejected. Readback requires a valid, nonfuture UTC observation time. Before publishing, the window validates that its existing snapshots table is managed Delta and the Bronze, Silver, and Gold projections are views with the expected ownership markers and SQL definitions. The writer must be able to read those definitions. An unchanged replay keeps the previous observation time and originating commit. On a failed readback, inspect the warehouse statement and latest snapshot before retrying the workflow. The job serializes publishers. Do not run concurrent independent writers. The deployment lock also prevents new scheduled refreshes. To recover an older definition or window, review the retained snapshot and restore the selected contract through a tested PR. No automatic purge or migration of existing objects runs here.

```sql
SELECT observed_at, source_name, snapshot_id, source_revision
FROM workspace.retail_public.snapshots
ORDER BY observed_at DESC LIMIT 5
```

The full-history publisher checks a canonical GitHub run and attempt before creating warehouse objects. Its upload is hashed and read through the same file handle. Before merging, readback rejects malformed counts, nonpositive observation keys, future UTC dates and negative prices while preserving eligible records with missing optional metadata. A failure launching one publisher is recorded independently of the other lane.

An unchanged snapshot can reuse an earlier committed receipt for the same verified payload. A matching payload from a later observation, or from a different commit at the same observation instant, cannot certify the current refresh. The latest timestamp must identify exactly one snapshot with the expected Open Prices source name and URL.

### SQL result integrity

The refresh reads at most 20 inline JSON rows per verification query. It rejects inconsistent column positions, row widths and chunk metadata before using results as publication evidence. A successful empty query can return zero chunks.

### Fetch and publication integrity

Each successful GitHub Actions fetch step records the SHA-256 of the exact bytes it staged in its own step output. Publication requires the matching snapshot or history digest before parsing that receipt. The history manifest also pins the Parquet digest. Replacing a staged file together with its local checksum cannot certify the replacement. A missing or wrong digest blocks that input while the other validated input can proceed. This protects the handoff within a trusted runner and assumes trustworthy fetch code. For local staging, supply a separate `GITHUB_OUTPUT` file per fetch. Ordinary unstaged snapshot previews do not need it.

The latest-window publisher checks its 30-minute fetch limit again immediately before submitting the insert. Bronze, Silver and Gold must each report the exact staged count even when the warehouse validation flag is true. These safeguards are tested with simulated responses and clocks.

The refresh checks HTTP status and, when supplied, a single matching Content-Length on the public page, history metadata and warehouse JSON responses. A source error alongside items, a late warehouse result or a successful statement carrying an error cannot certify the refresh. An unchanged snapshot may reuse its earlier receipt only when that receipt covers the observation dates. Staged window and history inputs must be regular files, with symbolic links and pipes rejected before reading.

### Table widget compatibility

The dashboard files use the Databricks AI/BI version 2 table specification. Each column binds its query field and display label. Review the [Databricks Labs Lakeview model](https://github.com/databrickslabs/lsql/blob/main/src/databricks/labs/lsql/lakeview/model.py) before adding legacy rendering options. After sync, check table rendering separately from SQL results and published dashboard access.

Keep each text widget line in its own JSON array entry, including blank lines. Databricks splits embedded newlines on export, which can otherwise block Git folder updates even when the displayed text matches.

Preserve the exported page key order as well. Databricks writes layout before pageType and layoutVersion. Git compares the serialized bytes even when two definitions parse to identical JSON.

For a single inline SQL result, any byte counts supplied by the manifest, its chunk description and the result must agree and be nonnegative signed 64-bit integers. Missing counts are allowed. An absent, null or empty external link list is compatible with inline data. Nonempty links, malformed lists and continuation markers still block publication. These cases were tested with synthetic responses.

Open `market_prices` for both the **Current** and **History** tabs. The standalone `price_history` dashboard retains its existing links. Both history views use the same archive queries.
