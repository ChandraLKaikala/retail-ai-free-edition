"""Reviewed read-only validation and explicit diagnostics for Retail Bronze."""

import hashlib
import json


def quality_rule_revision(rule):
    """Fingerprint the rule identity and settings actually used by an evaluation."""
    fields = (rule.rule_id, rule.dataset, rule.field, rule.rule_type, rule.severity,
              rule.threshold, rule.check_expression)
    payload = json.dumps(fields, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def settled_payment_mismatches(CAT):
    """Return a diagnostic query for orders without settled payments matching their totals."""
    return f"""
    WITH paid AS (
        SELECT order_id, COUNT(*) AS settled_count,
               SUM(CASE WHEN amount IS NULL THEN 1 ELSE 0 END) AS null_amounts,
               SUM(CAST(amount AS DECIMAL(18,2))) AS settled_amount
        FROM {CAT}.retail_bronze.payments
        WHERE status IN ('Completed', 'Refunded')
        GROUP BY order_id
    )
    SELECT o.order_id, p.settled_amount
    FROM {CAT}.retail_bronze.orders o LEFT JOIN paid p ON p.order_id = o.order_id
    WHERE p.order_id IS NULL OR p.settled_count <> 1 OR p.null_amounts <> 0
       OR o.order_total IS NULL OR o.discount_amount IS NULL OR o.tax_amount IS NULL
       OR ABS(p.settled_amount - (CAST(o.order_total AS DECIMAL(18,2))
         - CAST(o.discount_amount AS DECIMAL(18,2)) + CAST(o.tax_amount AS DECIMAL(18,2)))) > 0.01
    """


def required_business_date_queries(CAT):
    """Share exact reviewed SQL with the independent runtime validator."""
    return {
        "QR004": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.customers WHERE try_cast(registration_date AS DATE) IS NULL OR try_cast(registration_date AS DATE) > current_date()",
        "QR007": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders WHERE try_cast(order_date AS DATE) IS NULL OR try_cast(order_date AS DATE) > current_date()",
        "QR035": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.shipments WHERE try_cast(ship_date AS DATE) IS NULL OR try_cast(ship_date AS DATE) > current_date() OR (actual_delivery IS NOT NULL AND (try_cast(actual_delivery AS DATE) IS NULL OR try_cast(actual_delivery AS DATE)<try_cast(ship_date AS DATE) OR try_cast(actual_delivery AS DATE)>current_date()))",
        "QR036": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.returns r JOIN {CAT}.retail_bronze.orders o ON r.order_id=o.order_id WHERE try_cast(r.return_date AS DATE) IS NULL OR try_cast(o.order_date AS DATE) IS NULL OR try_cast(r.return_date AS DATE)<=try_cast(o.order_date AS DATE) OR try_cast(r.return_date AS DATE)>current_date()",
    }


def reviewed_rules(CAT):
    date_queries = required_business_date_queries(CAT)
    return [
      ("QR001","customers","customer_id","uniqueness","No duplicate customer IDs","critical",0.0,True,f"SELECT COUNT(*) - COUNT(DISTINCT customer_id) FROM {CAT}.retail_bronze.customers"),
      ("QR002","customers","email","completeness","Email is populated","error",1.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.customers WHERE email IS NULL OR TRIM(email) = ''"),
      ("QR003","customers","email","validity","Email has a basic valid shape","warning",5.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.customers WHERE email IS NULL OR email NOT LIKE '%@%.%'"),
      ("QR004","customers","registration_date","validity","Registration date is present, valid and not in the future","error",0.0,True,date_queries["QR004"]),
      ("QR005","orders","customer_id","referential_integrity","Orders reference valid customers","critical",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders o WHERE NOT EXISTS (SELECT 1 FROM {CAT}.retail_bronze.customers c WHERE c.customer_id = o.customer_id)"),
      ("QR006","orders","order_total","validity","Gross order total is positive","error",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders WHERE order_total IS NULL OR order_total <= 0"),
      ("QR007","orders","order_date","timeliness","Order date is present, valid and not in the future","error",0.0,True,date_queries["QR007"]),
      ("QR008","order_items","quantity","validity","Item quantity is positive","error",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.order_items WHERE quantity IS NULL OR quantity <= 0"),
      ("QR009","order_items","unit_price","validity","Item price is positive","error",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.order_items WHERE unit_price IS NULL OR unit_price <= 0"),
      ("QR010","payments","amount","validity","Payment/refund amount is positive","error",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.payments WHERE amount IS NULL OR amount <= 0"),
      ("QR011","payments","order_id","referential_integrity","Payments reference valid orders","critical",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.payments p WHERE NOT EXISTS (SELECT 1 FROM {CAT}.retail_bronze.orders o WHERE o.order_id = p.order_id)"),
      ("QR012","products","product_id","uniqueness","No duplicate product IDs","critical",0.0,True,f"SELECT COUNT(*) - COUNT(DISTINCT product_id) FROM {CAT}.retail_bronze.products"),
      ("QR013","products","price","validity","Product price is positive","error",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.products WHERE price IS NULL OR price <= 0"),
      ("QR014","inventory_events","quantity","validity","Inventory movement is non-zero; signed quantities are valid","informational",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.inventory_events WHERE quantity IS NULL OR quantity = 0"),
      ("QR015","shipments","order_id","referential_integrity","Shipments reference valid orders","error",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.shipments s WHERE NOT EXISTS (SELECT 1 FROM {CAT}.retail_bronze.orders o WHERE o.order_id = s.order_id)"),
      ("QR016","clickstream_events","session_id","completeness","Clickstream session is populated","warning",2.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.clickstream_events WHERE session_id IS NULL OR TRIM(session_id)=''"),
      ("QR017","support_tickets","customer_id","referential_integrity","Tickets reference valid customers","error",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.support_tickets t WHERE NOT EXISTS (SELECT 1 FROM {CAT}.retail_bronze.customers c WHERE c.customer_id = t.customer_id)"),
      ("QR018","returns","order_id","referential_integrity","Returns reference valid orders","error",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.returns r WHERE NOT EXISTS (SELECT 1 FROM {CAT}.retail_bronze.orders o WHERE o.order_id = r.order_id)"),
      ("QR019","customers","customer_segment","validity","Customer segment is recognized","warning",5.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.customers WHERE customer_segment IS NULL OR customer_segment NOT IN ('Basic','Standard','Premium','VIP')"),
      ("QR020","orders","status","validity","Order status is recognized","warning",2.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders WHERE status IS NULL OR status NOT IN ('Processing','Shipped','Completed','Cancelled','Returned')"),
      ("QR021","products","category_id","referential_integrity","Products reference valid categories","warning",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.products p WHERE NOT EXISTS (SELECT 1 FROM {CAT}.retail_bronze.categories c WHERE c.category_id = p.category_id)"),
      ("QR022","shipments","status","validity","Shipment status is recognized","warning",2.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.shipments WHERE status IS NULL OR status NOT IN ('Processing','In Transit','Delivered','Failed')"),
      ("QR023","payments","status","validity","Payment status is recognized","warning",2.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.payments WHERE status IS NULL OR status NOT IN ('Completed','Failed','Refunded')"),
      ("QR024","customers","country","validity","Country code is two characters","warning",5.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.customers WHERE country IS NULL OR LENGTH(country) != 2"),
      ("QR025","orders","order_total","consistency","Gross order total reconciles to item lines","error",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders o LEFT JOIN (SELECT order_id, ROUND(SUM(line_total),2) item_total FROM {CAT}.retail_bronze.order_items GROUP BY order_id HAVING COUNT(*) = COUNT(line_total)) i ON o.order_id=i.order_id WHERE o.order_total IS NULL OR i.item_total IS NULL OR ROUND(ABS(o.order_total-i.item_total),2)>0.01"),
      ("QR026","orders","discount_amount","consistency","Header discount reconciles to line discounts","error",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders o LEFT JOIN (SELECT order_id, ROUND(SUM(CAST(line_total AS DECIMAL(18,2))*CAST(discount_pct AS DECIMAL(18,6))),2) discount_total FROM {CAT}.retail_bronze.order_items GROUP BY order_id HAVING COUNT(*) = COUNT(line_total) AND COUNT(*) = COUNT(discount_pct)) i ON o.order_id=i.order_id WHERE o.discount_amount IS NULL OR i.discount_total IS NULL OR ABS(CAST(o.discount_amount AS DECIMAL(18,2))-i.discount_total)>0.01"),
      ("QR027","orders","tax_amount","consistency","Tax equals 8% of discounted gross","error",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders WHERE tax_amount IS NULL OR order_total IS NULL OR discount_amount IS NULL OR ROUND(ABS(tax_amount-ROUND((order_total-discount_amount)*0.08,2)),2)>0.01"),
      ("QR028","returns","product_id","referential_integrity","Returned product belongs to the referenced order","critical",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.returns r WHERE NOT EXISTS (SELECT 1 FROM {CAT}.retail_bronze.order_items i WHERE i.order_id=r.order_id AND i.product_id=r.product_id)"),
      ("QR029","shipments","order_id","consistency","Cancelled orders are not shipped","error",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.shipments s JOIN {CAT}.retail_bronze.orders o ON s.order_id=o.order_id WHERE o.status='Cancelled'"),
      ("QR030","product_reviews","verified_purchase","referential_integrity","Verified reviews match an eligible completed/returned purchase","error",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.product_reviews r WHERE r.verified_purchase=true AND NOT EXISTS (SELECT 1 FROM {CAT}.retail_bronze.orders o JOIN {CAT}.retail_bronze.order_items i ON o.order_id=i.order_id WHERE o.customer_id=r.customer_id AND i.product_id=r.product_id AND o.status IN ('Completed','Returned'))"),
      ("QR031","orders","status","consistency","Every Returned order has an approved return","critical",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders o WHERE o.status='Returned' AND NOT EXISTS (SELECT 1 FROM {CAT}.retail_bronze.returns r WHERE r.order_id=o.order_id AND r.status='Approved')"),
      ("QR032","payments","status","consistency","Every non-cancelled order has a completed payment","error",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders o WHERE o.status<>'Cancelled' AND NOT EXISTS (SELECT 1 FROM {CAT}.retail_bronze.payments p WHERE p.order_id=o.order_id AND p.status='Completed')"),
      ("QR033","payments","status","consistency","Cancelled orders do not retain a completed payment","error",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders o WHERE o.status='Cancelled' AND EXISTS (SELECT 1 FROM {CAT}.retail_bronze.payments p WHERE p.order_id=o.order_id AND p.status='Completed')"),
      ("QR034","inventory_events","quantity","consistency","Aggregate physical stock is not negative","error",0.0,True,f"SELECT COUNT(*) FROM (SELECT product_id,warehouse_id,SUM(quantity) AS stock FROM {CAT}.retail_bronze.inventory_events GROUP BY product_id,warehouse_id) x WHERE stock<0"),
      ("QR035","shipments","actual_delivery","consistency","Actual delivery is on/after ship date and not in the future","error",0.0,True,date_queries["QR035"]),
      ("QR036","returns","return_date","consistency","Return date is after the order date and not in the future","error",0.0,True,date_queries["QR036"]),
      ("QR037","orders","order_id","uniqueness","Order keys are present and unique","critical",0.0,True,f"SELECT COUNT(*) - COUNT(DISTINCT order_id) FROM {CAT}.retail_bronze.orders"),
      ("QR038","order_items","item_id","uniqueness","Item keys are present and unique","critical",0.0,True,f"SELECT COUNT(*) - COUNT(DISTINCT item_id) FROM {CAT}.retail_bronze.order_items"),
      ("QR039","payments","payment_id","uniqueness","Payment keys are present and unique","critical",0.0,True,f"SELECT COUNT(*) - COUNT(DISTINCT payment_id) FROM {CAT}.retail_bronze.payments"),
        ("QR040","orders","order_id","consistency","Each order has one settled payment matching its payable amount","error",0.0,True,
         f"SELECT COUNT(*) FROM ({settled_payment_mismatches(CAT)}) mismatches"),
    ]


def previous_rules(CAT):
    # Match the exact SQL already stored by setup. These strings are never executed.
    return {
        "QR004": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.customers WHERE to_date(registration_date) > current_date()",
        "QR007": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders WHERE to_date(order_date) > current_date()",
        "QR035": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.shipments WHERE actual_delivery IS NOT NULL AND (to_date(actual_delivery)<to_date(ship_date) OR to_date(actual_delivery)>current_date())",
        "QR036": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.returns r JOIN {CAT}.retail_bronze.orders o ON r.order_id=o.order_id WHERE to_date(r.return_date)<=to_date(o.order_date) OR to_date(r.return_date)>current_date()",
        "QR003": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.customers WHERE email NOT LIKE '%@%.%'",
        "QR006": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders WHERE order_total <= 0",
        "QR008": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.order_items WHERE quantity <= 0",
        "QR009": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.order_items WHERE unit_price <= 0",
        "QR010": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.payments WHERE amount <= 0",
        "QR013": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.products WHERE price <= 0",
        "QR014": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.inventory_events WHERE quantity = 0",
        "QR019": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.customers WHERE customer_segment NOT IN ('Basic','Standard','Premium','VIP')",
        "QR020": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders WHERE status NOT IN ('Processing','Shipped','Completed','Cancelled','Returned')",
        "QR022": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.shipments WHERE status NOT IN ('Processing','In Transit','Delivered','Failed')",
        "QR023": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.payments WHERE status NOT IN ('Completed','Failed','Refunded')",
        "QR024": f"SELECT COUNT(*) FROM {CAT}.retail_bronze.customers WHERE LENGTH(country) != 2",
        **{row[0]: row[8] for row in (
          ("QR025","orders","order_total","consistency","Gross order total reconciles to item lines","error",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders o JOIN (SELECT order_id, ROUND(SUM(line_total),2) item_total FROM {CAT}.retail_bronze.order_items GROUP BY order_id) i ON o.order_id=i.order_id WHERE ROUND(ABS(o.order_total-i.item_total),2)>0.01"),
          ("QR026","orders","discount_amount","consistency","Header discount reconciles to line discounts","error",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders o JOIN (SELECT order_id, ROUND(SUM(CAST(line_total AS DECIMAL(18,2))*CAST(discount_pct AS DECIMAL(18,6))),2) discount_total FROM {CAT}.retail_bronze.order_items GROUP BY order_id) i ON o.order_id=i.order_id WHERE ABS(CAST(o.discount_amount AS DECIMAL(18,2))-i.discount_total)>0.01"),
          ("QR027","orders","tax_amount","consistency","Tax equals 8% of discounted gross","error",0.0,True,f"SELECT COUNT(*) FROM {CAT}.retail_bronze.orders WHERE ROUND(ABS(tax_amount-ROUND((order_total-discount_amount)*0.08,2)),2)>0.01"),
        )}
    }


def diagnostic_queries(catalog):
    bronze = f"{catalog}.retail_bronze"
    return {
        "QR001": f"SELECT customer_id, COUNT(*) AS rows FROM {bronze}.customers GROUP BY customer_id HAVING customer_id IS NULL OR COUNT(*) > 1",
        "QR005": f"SELECT o.order_id FROM {bronze}.orders o LEFT ANTI JOIN {bronze}.customers c ON c.customer_id = o.customer_id",
        "QR025": f"""SELECT o.order_id, o.order_total, i.item_total FROM {bronze}.orders o
            LEFT JOIN (SELECT order_id, ROUND(SUM(line_total), 2) AS item_total FROM {bronze}.order_items
                       GROUP BY order_id HAVING COUNT(*) = COUNT(line_total)) i ON i.order_id = o.order_id
            WHERE o.order_total IS NULL OR i.item_total IS NULL OR ROUND(ABS(o.order_total-i.item_total), 2) > 0.01""",
        "QR026": f"""SELECT o.order_id, o.discount_amount, i.discount_total FROM {bronze}.orders o
            LEFT JOIN (SELECT order_id, ROUND(SUM(CAST(line_total AS DECIMAL(18,2))*CAST(discount_pct AS DECIMAL(18,6))),2) AS discount_total
                       FROM {bronze}.order_items GROUP BY order_id
                       HAVING COUNT(*) = COUNT(line_total) AND COUNT(*) = COUNT(discount_pct)) i ON i.order_id = o.order_id
            WHERE o.discount_amount IS NULL OR i.discount_total IS NULL OR ABS(CAST(o.discount_amount AS DECIMAL(18,2))-i.discount_total)>0.01""",
        "QR037": f"SELECT order_id, COUNT(*) AS rows FROM {bronze}.orders GROUP BY order_id HAVING order_id IS NULL OR COUNT(*) > 1",
        "QR038": f"SELECT item_id, COUNT(*) AS rows FROM {bronze}.order_items GROUP BY item_id HAVING item_id IS NULL OR COUNT(*) > 1",
        "QR039": f"SELECT payment_id, COUNT(*) AS rows FROM {bronze}.payments GROUP BY payment_id HAVING payment_id IS NULL OR COUNT(*) > 1",
        "QR040": settled_payment_mismatches(catalog),
    }


def redacted_diagnostic_summary(frame):
    """Return a bounded count without fetching source fields to the driver."""
    count = frame.limit(10).count()
    return f"Diagnostic matches counted (cap 10): {count}" if count else None


def authorized_query(rule, reviewed):
    expected = reviewed.get(rule.rule_id)
    if expected is None or (rule.dataset, rule.field, rule.check_expression) != (expected[1], expected[2], expected[8]):
        raise ValueError("Quality rule definition requires repository approval.")
    severity = getattr(rule, "severity", None)
    if not isinstance(severity, str) or severity not in {"critical", "error", "warning", "informational"}:
        raise ValueError("Quality rule severity must use a reviewed severity name.")
    return expected[8]


def evaluate_quality(total, failed, threshold):
    from decimal import Decimal, InvalidOperation
    from fractions import Fraction

    try:
        if type(threshold) not in (int, float, str, Decimal):
            raise TypeError("Unsupported threshold type")
        canonical = Decimal(str(threshold))
        if not canonical.is_finite() or not 0 <= canonical <= 100:
            raise ValueError("Threshold is outside the allowed range")
    except (TypeError, InvalidOperation, ValueError) as error:
        raise ValueError("Quality threshold must be finite and between 0 and 100.") from error
    if type(total) is not int or type(failed) is not int or not 0 <= failed <= total <= 2**63 - 1:
        raise ValueError("Quality violation count is outside the dataset size.")
    if total == 0:
        return 100.0, "FAIL"
    # Exact integer ratio for the outcome. Decimal's ambient precision and
    # the display rounding cannot turn a near-boundary failure into a pass.
    ratio = Fraction(failed * 100, total)
    return float(round(ratio, 4)), "PASS" if ratio <= canonical else "FAIL"
