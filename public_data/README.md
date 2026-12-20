# Public grocery price observations

This track uses community-reported grocery prices from **Open Food Facts Open Prices**, licensed under the Open Database License (ODbL) v1.0. Credit Open Food Facts Open Prices when redistributing the observations and follow the license terms for derivative databases. [Open Prices](https://prices.openfoodfacts.org/) · [ODbL v1.0](https://opendatacommons.org/licenses/odbl/1-0/)

Each refresh makes a single unauthenticated API request for the 100 most recently submitted observations. It includes records dated within the trailing 30 UTC calendar days, including the refresh date, and excludes duplicates identified by the source. Submission time controls which page is fetched. The dashboard’s observation date describes when the contributor observed the price. `observed_at` records when the snapshot was ingested. [Open Prices API feed](https://prices.openfoodfacts.org/api/v1/prices?size=100&order_by=-created)

Gold contains one row per included observation. `item_label` uses the public product barcode or category tag, and `country_code` can be null when the source omits it. `price` uses the reported currency and unit. `PRODUCT` is the reported price of a packaged product. Explicit units such as `KILOGRAM` preserve the reported basis. `UNSPECIFIED` marks a category observation with no reported unit. Compare prices only within the same currency, unit, and item. The snapshot reflects a limited set of contributions and supports price exploration.

The feed stores only the source observation identifier, observation date, country code, item identifiers, amount, currency, unit, discount flag, and snapshot provenance. It omits free-text labels, exact locations, proof and receipt details, and contributor information. Invalid current observations with malformed dates, amounts or required identifiers cause the refresh to fail.

The December 20, 2026 UTC adapter check returned 99 real observations dated November 28 through December 19 across seven currencies. This check verified the public fetch and normalization locally. GitHub validation and Databricks publication are tracked separately.

The synthetic end-to-end lakehouse remains the entry point for sales, inventory, streaming, and ML examples. [Retail AI project guide](../RetailAI_EndToEnd_Lakehouse/README.md)
