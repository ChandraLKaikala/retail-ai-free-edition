# Retail Bronze daily reconciliation

The scheduled daily profile produces 30 synthetic orders, with one item and one payment per order. Before recording Bronze completion, the notebook verifies the expected row count and the exact deterministic key range in each of those tables. It also verifies the item and payment links to their matching order IDs, and the business dates on orders and payments.

A duplicate, unexpected key, invalid date, or mismatched order link leaves the batch unfinished. Inspect the receipt and affected rows to identify any conflict, then use the existing explicit single-date reconciliation flow if the retained data can be recovered safely. The checks do not change the historical or expanded-scenario profiles.
