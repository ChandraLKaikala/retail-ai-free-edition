# Retail realtime parity check

Use [the read-only parity query](../sql/check_realtime_parity.sql) after the existing scheduled AvailableNow task and the existing on-demand Lakeflow pipeline have processed the same landing input. Compare a closed, nonempty period in a warehouse session reporting `UTC` or `Etc/UTC`, with minute-aligned `start_minute` and exclusive `end_minute` parameters no more than 24 hours apart. The query rejects an end later than its current execution timestamp. Supply the existing catalog as `target_catalog`.

The two streaming paths currently include cancelled orders in their retained sales calculation; batch Gold excludes them. The standard event generator emits Completed orders. Matching streams therefore does not prove parity with refund-aware batch accounting. Changing cancellation or monetary storage semantics requires approved historical sink reconciliation with both checkpoints preserved; the December 14 audit records the concrete generated-data discrepancy.

The query finds orders with events in the selected window and compares all their retained source events, including revisions moved outside the window. It ignores identical redeliveries and flags conflicting event IDs. It compares all business columns in both minute/channel outputs and checks for duplicate serving keys. Pipeline ingestion timestamps can differ and are excluded.

`MATCH` means both outputs contained serving rows and the compared inputs and business values agreed. An empty or unaligned window, different source histories, or an empty serving result cannot establish parity. A Lakeflow version that still sums historical events can legitimately report `OUTPUT_MISMATCH` when the AvailableNow path resolves current order state. Save the Databricks run and update IDs and compare again after the current-order implementation is deployed. The query uses the existing SQL warehouse and does not refresh either stream, write to a table, or change a checkpoint.


AvailableNow execution evidence accepts only a completed, uniquely identified
non-future attempt for the current checkpoint. Spark source-log filenames use
canonical numeric names such as `0` and `9.compact`. Zero-padded aliases make
maintenance evidence ambiguous. The notebook opens an attempt receipt after target setup, landing and source
construction, just before it starts AvailableNow. Databricks job task history
records startup failures before a receipt exists. The stream writes its
per-invocation monitoring summary before acknowledging success in the execution receipt. Finishing a failed
attempt tries to reconcile both records. A display error after finalization is
reported separately. If an audit write cannot complete, preserve the checkpoint
and compare the exact invocation across both tables before any repair.
