# Retail realtime parity check

Use [the read-only parity query](../sql/check_realtime_parity.sql) after the existing scheduled AvailableNow task and the existing on-demand Lakeflow pipeline have processed the same landing input. Compare a closed, nonempty period in a UTC warehouse session, with minute-aligned `start_minute` and exclusive `end_minute` parameters no more than 24 hours apart. Supply the existing catalog as `target_catalog`.

The query finds orders with events in the selected window and compares all their retained source events, including revisions moved outside the window. It ignores identical redeliveries and flags conflicting event IDs. It compares all business columns in both minute/channel outputs and checks for duplicate serving keys. Pipeline ingestion timestamps can differ and are excluded.

`MATCH` means both outputs contained serving rows and the compared inputs and business values agreed. An empty or unaligned window, different source histories, or an empty serving result cannot establish parity. A Lakeflow version that still sums historical events can legitimately report `OUTPUT_MISMATCH` when the AvailableNow path resolves current order state. Save the Databricks run and update IDs and compare again after the current-order implementation is deployed. The query does not start compute, refresh tables, or change a checkpoint.
