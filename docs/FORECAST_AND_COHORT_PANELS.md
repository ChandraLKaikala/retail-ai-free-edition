# Retail Gold forecast and customer-cohort panels

**Forecast accuracy by method** groups products by the baseline selected on the earlier backtest windows. The separate seven-day holdout supplies the error measurements. The WAPE column is the arithmetic mean of each eligible product’s weighted absolute percentage error. The dashboard shows the number of eligible products because zero observed demand makes that product’s WAPE undefined. Mean signed error includes products with zero observed demand. A positive value means average overprediction in units per product per day.

**Customer inactivity outcomes by scoring date** shows up to 30 model-version and feature-cutoff combinations. The sample size counts all stored sampled customers. The observed count and inactivity rate use only customers whose outcomes have matured. F1 uses predictions and outcomes for those same customers. An unobserved cohort has blank outcome metrics, and F1 also stays blank when its denominator is zero. The dashboard exposes aggregate counts and metrics.

These panels use two read-only queries in the existing Retail Gold explorer. Publication requires the dashboard identity to have access to the forecast and sampled-outcome tables and an available SQL warehouse.

The forecast runtime check verifies that the recorded order, order-item, and product Delta versions do not exceed their current source histories. A physical source replacement detected during validation invalidates that evidence.
