# Historical grocery prices

The source is the daily bulk Open Food Facts Open Prices export. Its Open Database License (ODbL) v1.0 requires attribution and share-alike for publicly used derivative databases. Credit Open Food Facts Open Prices when redistributing these observations. [Dataset and attribution](https://huggingface.co/datasets/openfoodfacts/open-prices) · [Daily Parquet](https://huggingface.co/datasets/openfoodfacts/open-prices/resolve/main/prices.parquet) · [ODbL v1.0](https://opendatacommons.org/licenses/odbl/1-0/)

The history refresh resolves the current source revision and downloads that revision’s Parquet over HTTPS without source credentials. It rejects ambiguous provenance JSON and verifies the full file against the publisher’s size and SHA-256 metadata. DuckDB 2.0.1 projects the approved fields to a sorted Parquet for publication. Databricks uses the stable source observation ID to insert new observations and update changed values, retaining previously published IDs. The recent dashboard shows a separate rolling sample. [Recent prices dashboard and refresh](README.md)

The historical table is `workspace.retail_public_history.observations`. Each row represents one observation of a reported grocery price. Source IDs must be positive and unique across the complete export, including marked duplicates. Duplicate references must be positive and cannot point to their own row. The projection excludes observations marked as duplicates by the source. It keeps world coverage, date gaps, null values, original currencies, price units and discount fields. Prices use exact Decimal values and include source-reported zeros. Compare observations for the same item, currency and unit. `PRODUCT` describes the total price of a packaged product without a source unit. `UNIT`, `KILOGRAM` and `LITER` correspond to explicit source units. Null values carry through when the source value is unknown or outside the accepted field format. Earlier dates can reflect contributions made after the observation date.

An observation date beyond the UTC acquisition date or a negative reported or undiscounted price, including amounts smaller than the published decimal scale, rejects the batch before publication. Before projection, the refresh checks the Parquet types of identifiers, dates, discount flags, amounts and text fields. Prices must fit DECIMAL(18,8) without rounding. Missing dates remain null. The workflow retains the last good history on a bad export.

Published fields contain the observation ID, observation date, country code, original currency, price unit, reported price, undiscounted price, product barcode or category tag, item type, and discount flag, along with ingestion metadata. The workflow publishes the sanitized Parquet only. Raw files stay in a private temporary directory for the duration of the projection. It omits contributor details, free-text labels, product images, exact locations, receipts and proof references.

The December 19, 2026 source revision `982c8534152e3eeb813becb02849ef3bfb190beb` yielded 350,339 observations from 358,822 source rows after excluding 8,483 source-marked duplicates. Dated observations span April 9, 2009 through December 18, 2026. The projection includes 95 reported currencies and 123 country codes, with 185 rows missing dates, 170 missing currencies, and 1,853 missing country codes. These totals describe the verified source revision. SQL readback measures the current Databricks table separately.

```sql
SELECT count(*) AS observation_count,
       min(observation_date) AS first_observation_date,
       max(observation_date) AS latest_observation_date,
       count(DISTINCT currency) AS currency_count,
       count(DISTINCT country_code) AS country_count,
       count_if(observation_date IS NULL) AS missing_date_count
FROM workspace.retail_public_history.observations
```

The refresh stages the current snapshot and history in separate GitHub Actions steps. Each input can publish only after its own fetch succeeds and the triggering main revision passes validation. If a fetch fails, the other input can still publish, and the workflow reports failure for the incomplete refresh.

Before merging into an existing table, the publisher checks that each staged key matches at most one target row. A duplicate match stops publication before the observations table is modified. The post-merge readback still verifies the committed rows.

The history publisher accepts only a managed Delta observations table. It validates the protected main revision before fetching and accepts only a small receipt containing the protected revision, upstream revision, Parquet digest, and locally validated row count. A warehouse projection with a different row count cannot reach MERGE. Invalid run attempts or column contracts stop before any warehouse request.

### Fetch and publication integrity

The protected history receipt records the UTC start of the download. Its age must be between zero and 30 minutes at publication entry and immediately before MERGE. This checks staging age, not how recently the provider published the export. If the receipt expires, rerun the fetch and publication workflow.

Each successful GitHub Actions fetch step records the SHA-256 of the exact bytes it staged in its own step output. Publication requires the matching snapshot or history digest before parsing that receipt. The history manifest also pins the Parquet digest. Replacing a staged file together with its local checksum cannot certify the replacement. A missing or wrong digest blocks that input while the other validated input can proceed. This protects the handoff within a trusted runner and assumes trustworthy fetch code. For local staging, supply a separate `GITHUB_OUTPUT` file per fetch. Ordinary unstaged snapshot previews do not need it.

History upload reads a private temporary copy made while verifying the Parquet digest. Changing the runner file after verification cannot change the bytes sent. Allow up to 200 MiB of additional temporary disk space for that copy. The fetch step also rejects existing scratch links, including dangling links.

The warehouse rejects staged rows with missing observation dates before writing history.
